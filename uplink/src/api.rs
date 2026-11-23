//! The HTTP API.
//!
//! Every route but `GET /api/health` requires `Authorization: Bearer KEY` with a key created by
//! `chaldea key new`. Responses are JSON; an error is `{"error": "..."}` with a 4xx or 5xx
//! status.

use std::convert::Infallible;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Extension, Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use futures_util::Stream;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::wrappers::BroadcastStream;

use crate::config::Config;
use crate::control::{self, Control, Operation, Refusal};
use crate::flare::{Flare, FlareError, Ls, Status};
use crate::keys::Keys;
use crate::metrics::{HISTORY_POINTS, Store};

/// How long a listing is reused. Each `flare orbit` query opens a session to every node.
const LS_TTL: Duration = Duration::from_secs(2);
const STATUS_TTL: Duration = Duration::from_secs(10);
/// Seconds of history `GET /api/metrics` returns when the request names no window.
const DEFAULT_WINDOW: u64 = 600;

type Cached<T> = tokio::sync::Mutex<Option<(Instant, Arc<T>)>>;

pub struct App {
    pub config: Config,
    pub flare: Flare,
    pub store: Arc<Store>,
    pub keys: Mutex<Keys>,
    pub flare_version: Option<String>,
    pub control: Control,
    /// Where the audit log is written.
    pub state_directory: PathBuf,
    ls: Cached<Ls>,
    status: Cached<Status>,
}

impl App {
    pub fn new(
        config: Config,
        flare: Flare,
        store: Arc<Store>,
        keys: Keys,
        flare_version: Option<String>,
        state_directory: PathBuf,
    ) -> Self {
        Self {
            config,
            flare,
            store,
            keys: Mutex::new(keys),
            flare_version,
            control: Control::default(),
            state_directory,
            ls: Cached::default(),
            status: Cached::default(),
        }
    }

    /// Forget the cached listing, so the next read shows what an operation changed.
    pub async fn invalidate(&self) {
        *self.ls.lock().await = None;
    }

    pub async fn ls(&self) -> Result<Arc<Ls>, FlareError> {
        let mut cached = self.ls.lock().await;
        if let Some((at, ls)) = cached.as_ref()
            && at.elapsed() < LS_TTL
        {
            return Ok(ls.clone());
        }
        let ls = Arc::new(self.flare.ls().await?);
        *cached = Some((Instant::now(), ls.clone()));
        Ok(ls)
    }

    async fn status(&self) -> Result<Arc<Status>, FlareError> {
        let mut cached = self.status.lock().await;
        if let Some((at, status)) = cached.as_ref()
            && at.elapsed() < STATUS_TTL
        {
            return Ok(status.clone());
        }
        let status = Arc::new(self.flare.status().await?);
        *cached = Some((Instant::now(), status.clone()));
        Ok(status)
    }
}

/// A JSON body ending in a newline, so that a shell prompt after `curl` starts on its own
/// line.
struct Json(Value);

impl IntoResponse for Json {
    fn into_response(self) -> Response {
        let mut body = self.0.to_string();
        body.push('\n');
        ([(header::CONTENT_TYPE, "application/json")], body).into_response()
    }
}

struct ApiError(StatusCode, String);

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (self.0, Json(json!({"error": self.1}))).into_response()
    }
}

impl From<FlareError> for ApiError {
    fn from(error: FlareError) -> Self {
        Self(StatusCode::BAD_GATEWAY, error.0)
    }
}

/// The name of the key a request presented.
#[derive(Clone)]
struct KeyName(String);

async fn authorize(State(app): State<Arc<App>>, mut request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim);
    let name = presented.and_then(|key| {
        let mut keys = app.keys.lock().unwrap();
        keys.refresh();
        keys.verify(key).map(str::to_owned)
    });
    if let Some(name) = name {
        request.extensions_mut().insert(KeyName(name));
        next.run(request).await
    } else {
        let mut response = ApiError(
            StatusCode::UNAUTHORIZED,
            "missing or invalid API key".into(),
        )
        .into_response();
        response.headers_mut().insert(
            header::WWW_AUTHENTICATE,
            header::HeaderValue::from_static("Bearer"),
        );
        response
    }
}

/// `url` with its host replaced: `http://spark-ky00:7777` and `10.0.20.11` give
/// `http://10.0.20.11:7777`.
fn with_host(url: &str, host: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return url.to_owned();
    };
    match rest.rsplit_once(':') {
        Some((_, port)) if port.bytes().all(|b| b.is_ascii_digit()) => {
            format!("{scheme}://{host}:{port}")
        }
        _ => format!("{scheme}://{host}"),
    }
}

async fn health(State(app): State<Arc<App>>) -> Json {
    Json(json!({
        "status": "ok",
        "version": env!("CARGO_PKG_VERSION"),
        "flare": {"program": app.flare.program, "version": app.flare_version},
        "metrics_stream": app.store.stream(),
    }))
}

/// Nodes with their memory, GPUs and the groups holding them, from the metrics stream; the
/// free space of each node's core cache from `flare orbit status`.
async fn cluster(State(app): State<Arc<App>>) -> Json {
    let live = app.store.live();
    let (status, warning) = match app.status().await {
        Ok(status) => (Some(status), None),
        Err(error) => (None, Some(error.0)),
    };
    let nodes: Vec<Value> = live["nodes"]
        .as_object()
        .into_iter()
        .flatten()
        .map(|(name, node)| {
            let mut node = node.clone();
            node["name"] = name.clone().into();
            node["disk_free"] = status
                .as_ref()
                .and_then(|status| status.nodes.iter().find(|node| &node.name == name))
                .and_then(|node| node.free_bytes)
                .into();
            node
        })
        .collect();
    Json(json!({
        "cluster": live["cluster"],
        "at": live["at"],
        "nodes": nodes,
        "warning": warning,
        "metrics_stream": app.store.stream(),
    }))
}

/// Saved groups with their state, and the retained runs that are no longer running.
async fn groups(State(app): State<Arc<App>>) -> Result<Json, ApiError> {
    let ls = app.ls().await?;
    let url = |url: &Option<String>| match (&app.config.public_host, url) {
        (Some(host), Some(url)) => Some(with_host(url, host)),
        (None, url) => url.clone(),
        (Some(_), None) => None,
    };
    // The running launch of a group name: its identifier and its ranks' nodes.
    let launch = |name: &str| {
        let mut ranks: Vec<(u32, &str, &str, u64)> = ls
            .nodes
            .iter()
            .flat_map(|node| {
                node.groups
                    .iter()
                    .filter(|run| run.running && run.name == name)
                    .map(|run| {
                        (
                            run.rank,
                            node.name.as_str(),
                            run.id.as_str(),
                            run.uptime_seconds,
                        )
                    })
            })
            .collect();
        ranks.sort();
        ranks.first().map(|&(_, _, id, uptime)| {
            json!({
                "id": id,
                "uptime_seconds": uptime,
                "serving": app.store.serving(name, id),
                // Requests in progress and queued: what a stop would interrupt.
                "active": app.store.activity(name).map(|(active, _)| active),
                "pending": app.store.activity(name).map(|(_, pending)| pending),
                "ranks": ranks
                    .iter()
                    .filter(|rank| rank.2 == id)
                    .map(|(rank, node, _, _)| json!({"node": node, "rank": rank}))
                    .collect::<Vec<_>>(),
            })
        })
    };
    let mut groups: Vec<Value> = ls
        .saved
        .iter()
        .map(|saved| {
            json!({
                "name": saved.name,
                "saved": true,
                "state": saved.state,
                "model": saved.model,
                "url": url(&saved.url),
                "core": saved.core,
                "nodes": saved.nodes,
                "launch": launch(&saved.name),
            })
        })
        .collect();
    // Groups started without a saved definition can be seen and stopped, not started.
    let mut unsaved: Vec<&str> = ls
        .nodes
        .iter()
        .flat_map(|node| &node.groups)
        .filter(|run| run.running && !ls.saved.iter().any(|saved| saved.name == run.name))
        .map(|run| run.name.as_str())
        .collect();
    unsaved.sort_unstable();
    unsaved.dedup();
    for name in unsaved {
        groups.push(json!({
            "name": name, "saved": false, "state": "running", "model": null, "url": null,
            "core": null, "nodes": [], "launch": launch(name),
        }));
    }
    let retained: Vec<Value> = ls
        .nodes
        .iter()
        .flat_map(|node| {
            node.groups.iter().filter(|run| !run.running).map(|run| {
                json!({
                    "id": run.id, "name": run.name, "node": node.name, "rank": run.rank,
                    "exit": run.exit, "model": run.model,
                })
            })
        })
        .collect();
    let unreachable: Vec<Value> = ls
        .nodes
        .iter()
        .filter(|node| !node.reachable)
        .map(|node| json!({"node": node.name, "error": node.error}))
        .collect();
    Ok(Json(json!({
        "cluster": ls.cluster,
        "groups": groups,
        "retained": retained,
        "unreachable": unreachable,
        "operation": app.control.snapshot(),
    })))
}

/// The operation in progress, or the last one; null before the first.
async fn operation(State(app): State<Arc<App>>) -> Json {
    Json(json!({"operation": app.control.snapshot()}))
}

impl From<Refusal> for Response {
    fn from(refusal: Refusal) -> Self {
        let (status, body) = match refusal {
            Refusal::Unknown(name) => (
                StatusCode::NOT_FOUND,
                json!({"error": format!("no saved group named {name}")}),
            ),
            Refusal::State(error) => (StatusCode::CONFLICT, json!({"error": error})),
            Refusal::Held { group, holders } => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "{} holds the nodes of {group}; stop it first or switch",
                        holders.join(", ")
                    ),
                    "holders": holders,
                }),
            ),
            Refusal::Active {
                group,
                active,
                pending,
            } => (
                StatusCode::CONFLICT,
                json!({
                    "error": format!(
                        "{group} is working on {active} requests with {pending} queued; \
                         repeat with force to stop it anyway"
                    ),
                    "busy": {"group": group, "active": active, "pending": pending},
                }),
            ),
            Refusal::Busy(running) => (
                StatusCode::CONFLICT,
                json!({"error": "another operation is running", "operation": running}),
            ),
        };
        (status, Json(body)).into_response()
    }
}

fn accepted(result: Result<Operation, Refusal>) -> Response {
    match result {
        Ok(operation) => {
            (StatusCode::ACCEPTED, Json(json!({"operation": operation}))).into_response()
        }
        Err(refusal) => refusal.into(),
    }
}

/// Body of the requests that stop a group. All fields are optional, and so is the body.
#[derive(Default, Deserialize)]
#[serde(default, deny_unknown_fields)]
struct StopOptions {
    /// Stop a group even while it works on requests.
    force: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct SwitchRequest {
    /// The saved group to start.
    to: String,
    #[serde(default)]
    force: bool,
}

/// An absent body is the defaults; a present one must be the expected JSON object.
fn body<T: Default + serde::de::DeserializeOwned>(bytes: &[u8]) -> Result<T, ApiError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(bytes).map_err(|error| {
        ApiError(
            StatusCode::BAD_REQUEST,
            format!("invalid request body: {error}"),
        )
    })
}

async fn start_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
) -> Response {
    accepted(control::start(&app, &name, &key).await)
}

async fn stop_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    Path(name): Path<String>,
    bytes: axum::body::Bytes,
) -> Response {
    match body::<StopOptions>(&bytes) {
        Ok(options) => accepted(control::stop(&app, &name, &key, options.force).await),
        Err(error) => error.into_response(),
    }
}

async fn switch_group(
    State(app): State<Arc<App>>,
    Extension(KeyName(key)): Extension<KeyName>,
    bytes: axum::body::Bytes,
) -> Response {
    match serde_json::from_slice::<SwitchRequest>(&bytes) {
        Ok(request) => accepted(control::switch(&app, &request.to, &key, request.force).await),
        Err(error) => ApiError(
            StatusCode::BAD_REQUEST,
            format!("expected {{\"to\": \"GROUP\"}}: {error}"),
        )
        .into_response(),
    }
}

#[derive(Deserialize)]
struct LogsQuery {
    /// A launch identifier of the group; the running launch when absent.
    launch: Option<String>,
}

/// Server-sent events with the output of one launch: a `line` event per line of
/// `flare orbit attach LAUNCH`, retained output first, then `end` when the stream closes.
async fn logs(
    State(app): State<Arc<App>>,
    Path(name): Path<String>,
    Query(query): Query<LogsQuery>,
) -> Result<Sse<impl Stream<Item = Result<Event, Infallible>>>, ApiError> {
    let ls = app.ls().await?;
    // Only a launch the listing shows for this group is attached to; the identifier becomes a
    // command-line word.
    let launch = ls
        .nodes
        .iter()
        .flat_map(|node| &node.groups)
        .filter(|run| run.name == name)
        .filter(|run| match &query.launch {
            Some(wanted) => &run.id == wanted,
            None => run.running,
        })
        .map(|run| run.id.clone())
        .next()
        .ok_or_else(|| {
            ApiError(
                StatusCode::NOT_FOUND,
                match &query.launch {
                    Some(wanted) => format!("group {name} has no launch {wanted}"),
                    None => format!("group {name} is not running; name a retained launch"),
                },
            )
        })?;
    let mut child = app.flare.attach(&launch).spawn().map_err(|error| {
        ApiError(
            StatusCode::BAD_GATEWAY,
            format!("cannot run flare orbit attach: {error}"),
        )
    })?;
    let (sender, receiver) = tokio::sync::mpsc::channel::<Event>(64);
    let stdout = child.stdout.take().expect("piped stdout");
    let stderr = child.stderr.take().expect("piped stderr");
    tokio::spawn(async move {
        use tokio::io::{AsyncBufReadExt, BufReader};
        let mut stdout = BufReader::new(stdout).lines();
        let mut stderr = BufReader::new(stderr).lines();
        let (mut out_open, mut err_open) = (true, true);
        while out_open || err_open {
            let line = tokio::select! {
                // The client went away: dropping the child ends `flare orbit attach`.
                _ = sender.closed() => return,
                line = stdout.next_line(), if out_open => match line {
                    Ok(Some(line)) => line,
                    _ => { out_open = false; continue }
                },
                line = stderr.next_line(), if err_open => match line {
                    Ok(Some(line)) => line,
                    _ => { err_open = false; continue }
                },
            };
            if sender
                .send(Event::default().event("line").data(line))
                .await
                .is_err()
            {
                return;
            }
        }
        let _ = child.wait().await;
        let _ = sender
            .send(Event::default().event("end").data(launch))
            .await;
    });
    let events = tokio_stream::wrappers::ReceiverStream::new(receiver).map(Ok);
    Ok(Sse::new(events).keep_alive(KeepAlive::default()))
}

#[derive(Deserialize)]
struct MetricsQuery {
    /// Seconds of history, at most the hour Uplink keeps.
    window: Option<u64>,
    /// Only this group's history.
    group: Option<String>,
}

async fn metrics(State(app): State<Arc<App>>, Query(query): Query<MetricsQuery>) -> Json {
    let window = query
        .window
        .unwrap_or(DEFAULT_WINDOW)
        .min(HISTORY_POINTS as u64);
    Json(app.store.history(window, query.group.as_deref()))
}

/// Server-sent events: one `sample` event per second with the live view of every group and
/// node, the same object `GET /api/metrics` returns without the `series`.
async fn stream(State(app): State<Arc<App>>) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let first = app.store.live().to_string();
    let later = BroadcastStream::new(app.store.subscribe())
        // A subscriber that fell behind skips the samples it missed.
        .filter_map(|tick| async move { tick.ok() })
        .map(|tick| tick.as_str().to_owned());
    let events = futures_util::stream::once(async move { first })
        .chain(later)
        .map(|data| Ok(Event::default().event("sample").data(data)));
    Sse::new(events).keep_alive(KeepAlive::default())
}

pub fn router(app: Arc<App>) -> Router {
    let protected = Router::new()
        .route("/api/cluster", get(cluster))
        .route("/api/groups", get(groups))
        .route("/api/groups/{name}/start", post(start_group))
        .route("/api/groups/{name}/stop", post(stop_group))
        .route("/api/groups/{name}/logs", get(logs))
        .route("/api/switch", post(switch_group))
        .route("/api/operation", get(operation))
        .route("/api/metrics", get(metrics))
        .route("/api/metrics/stream", get(stream))
        .route_layer(middleware::from_fn_with_state(app.clone(), authorize));
    Router::new()
        .route("/api/health", get(health))
        .merge(protected)
        .fallback(|| async { ApiError(StatusCode::NOT_FOUND, "no such route".into()) })
        .with_state(app)
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use http_body_util::BodyExt;
    use std::path::PathBuf;
    use tower::ServiceExt;

    /// An app over the recorded metrics and the fake `flare` that replays the recorded
    /// listings, with one key. Returns the app's router and the key's secret.
    fn app(name: &str, public_host: Option<&str>) -> (Router, String) {
        let directory =
            std::env::temp_dir().join(format!("chaldea-api-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("test").unwrap();
        let flare = Flare {
            program: PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            cluster: Some("sparks".into()),
            environment: Vec::new(),
        };
        let config = Config {
            public_host: public_host.map(str::to_owned),
            ..Config::default()
        };
        let store = Arc::new(crate::metrics::tests::recorded());
        let app = App::new(
            config,
            flare,
            store,
            keys,
            Some("flare fake".into()),
            directory.clone(),
        );
        (router(Arc::new(app)), secret)
    }

    async fn get_json(router: &Router, path: &str, key: Option<&str>) -> (StatusCode, Value) {
        let mut request = axum::http::Request::builder().uri(path);
        if let Some(key) = key {
            request = request.header("authorization", format!("Bearer {key}"));
        }
        let response = router
            .clone()
            .oneshot(request.body(Body::empty()).unwrap())
            .await
            .unwrap();
        let status = response.status();
        assert_eq!(
            response.headers()["content-type"],
            "application/json",
            "{path}"
        );
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert!(bytes.ends_with(b"}\n"), "{path}");
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// An app over the fake cluster of `tests/fake-flare`: three saved groups sharing two
    /// nodes, none running. Its metrics stream is supervised as in the server.
    fn cluster_app(name: &str, extra: &[(&str, &str)], pre_start: &[&str]) -> (Router, String) {
        let directory =
            std::env::temp_dir().join(format!("chaldea-control-{name}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        let mut keys = Keys::open(&directory).unwrap();
        let secret = keys.create("aurora").unwrap();
        let mut environment = vec![
            (
                "FAKE_FLARE_STATE".to_owned(),
                directory.join("cluster").display().to_string(),
            ),
            ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
            ("FAKE_FLARE_LOAD".to_owned(), "0.4".to_owned()),
        ];
        environment.extend(
            extra
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned())),
        );
        let flare = Flare {
            program: PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
            cluster: Some("sparks".into()),
            environment,
        };
        let config = Config {
            pre_start: pre_start.iter().map(|word| (*word).to_owned()).collect(),
            start_timeout_seconds: 20,
            ..Config::default()
        };
        let store = Arc::new(Store::new());
        tokio::spawn(crate::metrics::supervise(flare.clone(), store.clone()));
        let app = App::new(config, flare, store, keys, None, directory.join("state"));
        (router(Arc::new(app)), secret)
    }

    async fn post_json(router: &Router, path: &str, key: &str, body: &str) -> (StatusCode, Value) {
        let request = axum::http::Request::builder()
            .method("POST")
            .uri(path)
            .header("authorization", format!("Bearer {key}"))
            .body(Body::from(body.to_owned()))
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        let status = response.status();
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        (status, serde_json::from_slice(&bytes).unwrap())
    }

    /// The operation once it is no longer running.
    async fn finished(router: &Router, key: &str) -> Value {
        for _ in 0..200 {
            let (_, body) = get_json(router, "/api/operation", Some(key)).await;
            if body["operation"]["state"] != "running" {
                return body["operation"].clone();
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("the operation did not finish");
    }

    async fn states(router: &Router, key: &str) -> Vec<(String, String)> {
        let (_, body) = get_json(router, "/api/groups", Some(key)).await;
        body["groups"]
            .as_array()
            .unwrap()
            .iter()
            .map(|group| {
                (
                    group["name"].as_str().unwrap().to_owned(),
                    group["state"].as_str().unwrap().to_owned(),
                )
            })
            .collect()
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_group_is_started_switched_and_stopped() {
        let (router, key) = cluster_app("flow", &[], &[]);
        let (_, body) = get_json(&router, "/api/operation", Some(&key)).await;
        assert_eq!(body["operation"], Value::Null);

        let (status, body) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["operation"]["kind"], "start");
        assert_eq!(body["operation"]["state"], "running");
        assert_eq!(body["operation"]["requested_by"], "aurora");
        // A second request while it runs is refused.
        let (status, body) = post_json(&router, "/api/groups/mimo26f/start", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert!(
            body["error"] == "another operation is running" || body["holders"] == json!(["glm53f"]),
            "{body}"
        );
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["phase"], "serving");
        assert_eq!(operation["launch"], "glm53f-20260101T000000Z-0001");
        let log = operation["log"].as_array().unwrap();
        assert_eq!(log[0], "$ flare orbit run --name glm53f --detach");
        assert!(
            log.iter()
                .any(|line| line.as_str().unwrap().contains("started; once loaded"))
        );
        let (_, body) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(body["groups"][2]["launch"]["serving"], true);
        assert_eq!(body["groups"][2]["launch"]["active"], 0);
        assert_eq!(body["operation"]["id"], 1);

        // Starting another group does not stop this one; switching does.
        let (status, body) = post_json(&router, "/api/groups/mimo26f/start", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["holders"], json!(["glm53f"]));
        let (status, body) = post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "group glm53f is already running");
        let (status, body) = post_json(&router, "/api/switch", &key, r#"{"to":"mimo26f"}"#).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(body["operation"]["stops"], json!(["glm53f"]));
        assert_eq!(body["operation"]["phase"], "stopping");
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["launch"], "mimo26f-20260101T000000Z-0002");
        assert_eq!(
            states(&router, &key).await,
            [
                ("mimo26f", "running"),
                ("dsv4f", "stopped"),
                ("glm53f", "stopped")
            ]
            .map(|(name, state)| (name.to_owned(), state.to_owned()))
        );

        let (status, _) = post_json(&router, "/api/groups/mimo26f/stop", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        assert_eq!(operation["phase"], "stopped");
        let (status, body) = post_json(&router, "/api/groups/mimo26f/stop", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT);
        assert_eq!(body["error"], "group mimo26f is not running");

        let (status, body) = post_json(&router, "/api/groups/absent/start", &key, "").await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "no saved group named absent");
        let (status, _) = post_json(&router, "/api/switch", &key, r#"{"group":"x"}"#).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_launch_that_exits_fails_the_start_with_its_output() {
        let (router, key) = cluster_app("fail", &[("FAKE_FLARE_FAIL", "dsv4f")], &[]);
        let (status, _) = post_json(&router, "/api/groups/dsv4f/start", &key, "").await;
        assert_eq!(status, StatusCode::ACCEPTED);
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "failed", "{operation}");
        assert_eq!(operation["phase"], "loading");
        assert_eq!(
            operation["error"],
            "launch dsv4f-20260101T000000Z-0001 exited with status 1 before serving"
        );
        let log: Vec<&str> = operation["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(
            log.contains(&"[rank 0 spark-ky00] [  FAILED  ] Load weights.  0.1s"),
            "{log:?}"
        );
        // Nothing is restarted: the group is stopped and the failed launch is retained.
        let (_, body) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(body["groups"][1]["state"], "stopped");
        assert_eq!(body["retained"][0]["exit"], 1);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_busy_group_is_stopped_only_with_force() {
        let (router, key) = cluster_app("busy", &[("FAKE_FLARE_ACTIVE", "3")], &[]);
        post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(finished(&router, &key).await["state"], "succeeded");
        // The serving group reports three requests in progress.
        tokio::time::sleep(Duration::from_millis(300)).await;
        let (status, body) = post_json(&router, "/api/groups/glm53f/stop", &key, "").await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(
            body["busy"],
            json!({"group": "glm53f", "active": 3, "pending": 0})
        );
        let (status, body) = post_json(&router, "/api/switch", &key, r#"{"to":"dsv4f"}"#).await;
        assert_eq!(status, StatusCode::CONFLICT, "{body}");
        assert_eq!(body["busy"]["group"], "glm53f");
        let (status, body) = post_json(
            &router,
            "/api/groups/glm53f/stop",
            &key,
            r#"{"force":true}"#,
        )
        .await;
        assert_eq!(status, StatusCode::ACCEPTED, "{body}");
        assert_eq!(finished(&router, &key).await["state"], "succeeded");
        let (status, _) = post_json(&router, "/api/groups/glm53f/stop", &key, "{force}").await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_pre_start_command_runs_before_the_start_and_may_fail() {
        let script = "echo purged for $CHALDEA_GROUP on $CHALDEA_NODES; exit 3";
        let (router, key) = cluster_app("hook", &[], &["sh", "-c", script]);
        post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        let operation = finished(&router, &key).await;
        assert_eq!(operation["state"], "succeeded", "{operation}");
        let log: Vec<&str> = operation["log"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert_eq!(log[0], format!("$ sh -c {script}"));
        assert_eq!(log[1], "purged for glm53f on spark-ky00 spark-ky01");
        assert_eq!(
            log[2],
            "the pre-start command failed (exit status: 3); starting anyway"
        );
        assert_eq!(log[3], "$ flare orbit run --name glm53f --detach");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_log_stream_follows_one_launch() {
        let (router, key) = cluster_app("logs", &[], &[]);
        let (status, body) = get_json(&router, "/api/groups/glm53f/logs", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(
            body["error"],
            "group glm53f is not running; name a retained launch"
        );
        post_json(&router, "/api/groups/glm53f/start", &key, "").await;
        assert_eq!(finished(&router, &key).await["state"], "succeeded");

        let request = axum::http::Request::builder()
            .uri("/api/groups/glm53f/logs")
            .header("authorization", format!("Bearer {key}"))
            .body(Body::empty())
            .unwrap();
        let response = router.clone().oneshot(request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let mut text = String::new();
        // The launch keeps running, so the stream stays open: read until the server line.
        while !text.contains("Start server") {
            let frame = tokio::time::timeout(Duration::from_secs(10), body.frame())
                .await
                .expect("a log event")
                .expect("an open stream")
                .unwrap();
            text.push_str(std::str::from_utf8(frame.data_ref().unwrap()).unwrap());
        }
        assert!(
            text.starts_with("event: line\ndata: [rank 0 spark-ky00] [ PENDING  ] Verify core.")
        );
        drop(body);

        let (status, body) =
            get_json(&router, "/api/groups/glm53f/logs?launch=--help", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "group glm53f has no launch --help");
    }

    #[tokio::test]
    async fn health_is_open_and_everything_else_needs_a_key() {
        let (router, key) = app("auth", None);
        let (status, body) = get_json(&router, "/api/health", None).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["status"], "ok");
        assert_eq!(body["flare"]["version"], "flare fake");
        assert_eq!(body["metrics_stream"]["samples"], 15);

        for path in [
            "/api/cluster",
            "/api/groups",
            "/api/metrics",
            "/api/metrics/stream",
        ] {
            let (status, body) = get_json(&router, path, None).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
            assert_eq!(body["error"], "missing or invalid API key");
            let (status, _) = get_json(&router, path, Some("chu_wrong")).await;
            assert_eq!(status, StatusCode::UNAUTHORIZED, "{path}");
        }
        let (status, _) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = get_json(&router, "/api/nothing", Some(&key)).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert_eq!(body["error"], "no such route");
    }

    #[tokio::test]
    async fn groups_list_saved_definitions_with_the_running_launch() {
        let (router, key) = app("groups", Some("10.0.20.11"));
        let (status, body) = get_json(&router, "/api/groups", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["cluster"], "sparks");
        let groups = body["groups"].as_array().unwrap();
        assert_eq!(groups.len(), 3);
        assert_eq!(groups[0]["name"], "mimo26f");
        assert_eq!(groups[0]["state"], "stopped");
        assert_eq!(groups[0]["launch"], Value::Null);
        assert_eq!(groups[0]["url"], "http://10.0.20.11:7777");
        let glm = &groups[2];
        assert_eq!(glm["state"], "running");
        assert_eq!(glm["model"], "GLM-5.3-Flash");
        assert_eq!(glm["launch"]["id"], "glm53f-20261118T044715Z-6014");
        assert_eq!(glm["launch"]["serving"], true);
        assert_eq!(
            glm["launch"]["ranks"],
            json!([{"node": "spark-ky00", "rank": 0}, {"node": "spark-ky01", "rank": 1}])
        );
        assert_eq!(body["retained"], json!([]));
        assert_eq!(body["unreachable"], json!([]));
    }

    #[tokio::test]
    async fn cluster_reports_memory_gpus_and_disk() {
        let (router, key) = app("cluster", None);
        let (status, body) = get_json(&router, "/api/cluster", Some(&key)).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["warning"], Value::Null);
        let node = &body["nodes"][0];
        assert_eq!(node["name"], "spark-ky00");
        assert_eq!(node["memory_kind"], "unified");
        assert_eq!(node["memory_total"], 130_661_068_800u64);
        assert_eq!(node["disk_free"], 1_395_673_260_032u64);
        assert_eq!(node["gpus"][0]["group"], "glm53f");
        assert_eq!(node["gpus"][0]["temperature"], 60);
    }

    #[tokio::test]
    async fn metrics_return_the_requested_window() {
        let (router, key) = app("metrics", None);
        let (_, body) = get_json(&router, "/api/metrics?window=5&group=glm53f", Some(&key)).await;
        assert_eq!(body["window_seconds"], 5);
        let group = &body["groups"]["glm53f"];
        // The window counts back from the controller's clock at the last sample; rank zero's
        // metrics were read half a second before it, so five of its reads fall inside.
        assert_eq!(group["series"]["at"].as_array().unwrap().len(), 5);
        assert_eq!(
            body["nodes"]["spark-ky00"]["series"]["at"]
                .as_array()
                .unwrap()
                .len(),
            6
        );
        assert!(group["peaks"]["generation_tps"]["value"].as_f64().unwrap() > 0.0);
        let (_, body) = get_json(&router, "/api/metrics?window=999999", Some(&key)).await;
        assert_eq!(body["window_seconds"], 3600);
        let (_, body) = get_json(&router, "/api/metrics?group=absent", Some(&key)).await;
        assert_eq!(body["groups"], json!({}));
        assert!(body["nodes"]["spark-ky01"]["series"]["at"].is_array());
    }

    #[test]
    fn a_public_host_replaces_the_node_name_in_urls() {
        assert_eq!(
            with_host("http://spark-ky00:7777", "10.0.20.11"),
            "http://10.0.20.11:7777"
        );
        assert_eq!(
            with_host("http://[::1]:8000", "sparks.lan"),
            "http://sparks.lan:8000"
        );
        assert_eq!(with_host("http://spark-ky00", "a"), "http://a");
        assert_eq!(with_host("spark-ky00", "a"), "spark-ky00");
    }
}
