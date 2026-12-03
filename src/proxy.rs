use std::convert::Infallible;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::extract::{Request, State};
use axum::http::{HeaderMap, Method, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};

use bytes::Bytes;

use eventsource_stream::{EventStreamError, Eventsource};

use futures_util::{Stream, StreamExt};

use tokio::time::timeout;

use tracing::{error, info, warn};

use crate::state::AppState;

const MAX_BODY: usize = 64 * 1024 * 1024;

const DEFAULT_EVENT: &str = "message";

#[derive(thiserror::Error, Debug)]
pub enum Error {
  #[error("upstream request failed - {0}")]
  Request(#[from] reqwest::Error),

  #[error("upstream returned {0} - {1}")]
  Status(StatusCode, String),

  #[error("upstream stream error - {0}")]
  Stream(#[from] EventStreamError<reqwest::Error>),
}

enum Reply {
  Events(reqwest::Response),
  Body(reqwest::Response),
  Failure(reqwest::Response),
}

impl From<reqwest::Response> for Reply {
  fn from(response: reqwest::Response) -> Self {
    if !response.status().is_success() {
      return Reply::Failure(response);
    }
    let event_stream = response
      .headers()
      .get("content-type")
      .and_then(|value| value.to_str().ok())
      .map(|value| value.starts_with("text/event-stream"))
      .unwrap_or(false);
    if event_stream {
      Reply::Events(response)
    } else {
      Reply::Body(response)
    }
  }
}

pub fn router() -> Router<AppState> {
  Router::new().fallback(proxy)
}

async fn proxy(State(state): State<AppState>, request: Request) -> Response {
  let (parts, body) = request.into_parts();
  let body = match to_bytes(body, MAX_BODY).await {
    Ok(body) => body,
    Err(e) => {
      warn!("failed to read request body - {e}");
      return (StatusCode::BAD_REQUEST, "invalid request body").into_response();
    }
  };
  let path = parts
    .uri
    .path_and_query()
    .map(|pq| pq.as_str())
    .unwrap_or("/");
  let url = format!("{}{}", state.upstream, path);
  let headers = forward_headers(&parts.headers);
  info!("{} {}", parts.method, path);
  if parts.method == Method::POST && is_streaming(&body) {
    stream(state, parts.method, url, headers, body).await
  } else {
    forward(&state, parts.method, url, headers, body).await
  }
}

fn is_streaming(body: &[u8]) -> bool {
  serde_json::from_slice::<serde_json::Value>(body)
    .ok()
    .and_then(|body| body.get("stream").and_then(serde_json::Value::as_bool))
    .unwrap_or(false)
}

fn is_hop_by_hop(name: &str) -> bool {
  matches!(
    name,
    "host"
      | "connection"
      | "keep-alive"
      | "proxy-connection"
      | "proxy-authenticate"
      | "proxy-authorization"
      | "te"
      | "trailer"
      | "content-length"
      | "transfer-encoding"
      | "upgrade"
  )
}

fn forward_headers(headers: &HeaderMap) -> HeaderMap {
  let mut forwarded = HeaderMap::new();
  forwarded.extend(
    headers
      .iter()
      .filter(|(name, _)| !is_hop_by_hop(name.as_str()))
      .map(|(name, value)| (name.clone(), value.clone())),
  );
  forwarded
}

async fn stream(
  state: AppState,
  method: Method,
  url: String,
  mut headers: HeaderMap,
  body: Bytes,
) -> Response {
  let AppState {
    http, heartbeat, ..
  } = state;

  headers.remove("accept-encoding");

  let mut pending = Box::pin(
    http
      .request(method, &url)
      .headers(headers)
      .body(body)
      .send(),
  );

  match timeout(heartbeat, &mut pending).await {
    Ok(Ok(response)) => match Reply::from(response) {
      Reply::Events(response) => {
        let headers = forward_headers(response.headers());
        let mut proxied = sse(relay(response), heartbeat);
        proxied.headers_mut().extend(headers);
        proxied
      }
      Reply::Body(response) | Reply::Failure(response) => passthrough(response),
    },
    Ok(Err(e)) => bad_gateway(Error::Request(e)),
    Err(_) => {
      info!("upstream silent for {heartbeat:?}, committing to sse");
      sse(deferred(pending), heartbeat)
    }
  }
}

fn sse<S>(events: S, heartbeat: Duration) -> Response
where
  S: Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
  Sse::new(events)
    .keep_alive(
      KeepAlive::new()
        .interval(heartbeat)
        .text("llama-cpr keepalive"),
    )
    .into_response()
}

fn deferred<F>(pending: F) -> impl Stream<Item = Result<Event, Infallible>> + Send + 'static
where
  F: Future<Output = Result<reqwest::Response, reqwest::Error>> + Send + 'static,
{
  async_stream::stream! {
    let response = match pending.await {
      Ok(response) => response,
      Err(e) => {
        let e = Error::Request(e);
        error!("{e}");
        yield Ok(sse_error(&e));
        return;
      }
    };
    match Reply::from(response) {
      Reply::Events(response) => {
        for await event in relay(response) {
          yield event;
        }
      }
      Reply::Body(response) => {
        warn!("upstream returned {} without an event stream", response.status());
        match response.text().await {
          Ok(body) => yield Ok(Event::default().data(body)),
          Err(e) => yield Ok(sse_error(&Error::Request(e))),
        }
      }
      Reply::Failure(response) => {
        let status = response.status();
        warn!("upstream returned {status} after sse commit");
        match response.text().await {
          Ok(body) => yield Ok(failure(status, body)),
          Err(e) => yield Ok(sse_error(&Error::Request(e))),
        }
      }
    }
  }
}

fn relay(
  response: reqwest::Response,
) -> impl Stream<Item = Result<Event, Infallible>> + Send + 'static {
  async_stream::stream! {
    let mut source = response.bytes_stream().eventsource();
    while let Some(event) = source.next().await {
      match event {
        Ok(event) => yield Ok(relayed(event)),
        Err(e) => {
          let e = Error::Stream(e);
          error!("{e}");
          yield Ok(sse_error(&e));
          break;
        }
      }
    }
  }
}

fn relayed(event: eventsource_stream::Event) -> Event {
  let mut relayed = Event::default().data(event.data);
  if event.event != DEFAULT_EVENT {
    relayed = relayed.event(event.event);
  }
  if !event.id.is_empty() {
    relayed = relayed.id(event.id);
  }
  if let Some(retry) = event.retry {
    relayed = relayed.retry(retry);
  }
  relayed
}

fn failure(status: StatusCode, body: String) -> Event {
  let carries_error = serde_json::from_str::<serde_json::Value>(&body)
    .ok()
    .map(|body| body.get("error").is_some())
    .unwrap_or(false);
  match carries_error {
    true => Event::default().data(body),
    false => sse_error(&Error::Status(status, body)),
  }
}

fn sse_error(e: &Error) -> Event {
  Event::default().data(serde_json::json!({ "error": { "message": e.to_string() } }).to_string())
}

async fn forward(
  state: &AppState,
  method: Method,
  url: String,
  headers: HeaderMap,
  body: Bytes,
) -> Response {
  let response = state
    .http
    .request(method, &url)
    .headers(headers)
    .body(body)
    .send()
    .await;
  match response {
    Ok(response) => passthrough(response),
    Err(e) => bad_gateway(Error::Request(e)),
  }
}

fn passthrough(response: reqwest::Response) -> Response {
  let status = response.status();
  let headers = forward_headers(response.headers());
  let mut proxied = Response::new(Body::from_stream(response.bytes_stream()));
  *proxied.status_mut() = status;
  *proxied.headers_mut() = headers;
  proxied
}

fn bad_gateway(e: Error) -> Response {
  error!("{e}");
  (StatusCode::BAD_GATEWAY, e.to_string()).into_response()
}
