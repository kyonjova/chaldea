//! The HTTP API.
//!
//! Every route but `GET /api/health` requires `Authorization: Bearer KEY` with a key created by
//! `chaldea key new`. Responses are JSON; an error is `{"error": "..."}` with a 4xx or 5xx
//! status.

use std::convert::Infallible;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use axum::Router;
use axum::extract::{Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use futures_util::Stream;
use futures_util::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio_stream::wrappers::BroadcastStream;

use crate::config::Config;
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
    ) -> Self {
        Self {
            config,
            flare,
            store,
            keys: Mutex::new(keys),
            flare_version,
            ls: Cached::default(),
            status: Cached::default(),
        }
    }

    async fn ls(&self) -> Result<Arc<Ls>, FlareError> {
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

async fn authorize(State(app): State<Arc<App>>, request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(str::trim);
    let accepted = presented.is_some_and(|key| {
        let mut keys = app.keys.lock().unwrap();
        keys.refresh();
        keys.verify(key).is_some()
    });
    if accepted {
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
    })))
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
        };
        let config = Config {
            public_host: public_host.map(str::to_owned),
            ..Config::default()
        };
        let store = Arc::new(crate::metrics::tests::recorded());
        let app = App::new(config, flare, store, keys, Some("flare fake".into()));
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
