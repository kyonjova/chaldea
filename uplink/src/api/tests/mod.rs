use super::groups::with_host;
use super::*;
use crate::config::ServiceConfig;
use crate::{control, gateway};
use axum::body::Body;
use http_body_util::BodyExt;
use std::path::PathBuf;
use tower::ServiceExt;

mod auth_and_metrics;
mod catalog;
mod control_ops;
mod maint;
mod services_and_gateways;
mod ups_and_quiet;

const DEFAULT_POLL_INTERVAL: Duration = Duration::from_millis(25);
const DEFAULT_WAIT_TIMEOUT: Duration = Duration::from_secs(20);

fn fake_flare_path() -> PathBuf {
    PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare"))
}

fn fake_flare(env: Vec<(String, String)>) -> Flare {
    Flare::cli(fake_flare_path(), Some("sparks".into()), env)
}

fn temp_test_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("chaldea-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// Reusable test harness encapsulating temp dir, API keys, fake `flare`, `App`, and `Router`.
struct TestApp {
    dir: PathBuf,
    owns_dir: bool,
    state_dir: PathBuf,
    app: Arc<App>,
    router: Router,
    key: String,
    keys: HashMap<String, String>,
    metrics_task: Option<tokio::task::JoinHandle<()>>,
}

impl TestApp {
    fn builder(name: &str) -> TestAppBuilder {
        TestAppBuilder {
            name: name.to_owned(),
            dir: None,
            state_dir: None,
            config: Config::default(),
            flare: None,
            cluster_env: None,
            store: None,
            recorded_metrics: false,
            flare_version: None,
            scoped_keys: Vec::new(),
            restart_hook: None,
        }
    }

    fn key(&self, name: &str) -> &str {
        &self.keys[name]
    }

    fn cleanup(mut self) {
        self.owns_dir = true;
        drop(self);
    }
}

impl Drop for TestApp {
    fn drop(&mut self) {
        if let Some(task) = self.metrics_task.take() {
            task.abort();
        }
        if self.owns_dir {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }
}

struct TestAppBuilder {
    name: String,
    dir: Option<PathBuf>,
    state_dir: Option<PathBuf>,
    config: Config,
    flare: Option<Flare>,
    cluster_env: Option<Vec<(String, String)>>,
    store: Option<Arc<Store>>,
    recorded_metrics: bool,
    flare_version: Option<String>,
    scoped_keys: Vec<(String, KeyScope)>,
    restart_hook: Option<(RestartMode, RestartDispatcher)>,
}

impl TestAppBuilder {
    fn dir(mut self, dir: PathBuf) -> Self {
        self.dir = Some(dir);
        self
    }

    fn state_dir(mut self, state_dir: PathBuf) -> Self {
        self.state_dir = Some(state_dir);
        self
    }

    fn config(mut self, config: Config) -> Self {
        self.config = config;
        self
    }

    fn with_config(mut self, f: impl FnOnce(&mut Config)) -> Self {
        f(&mut self.config);
        self
    }

    fn flare(mut self, flare: Flare) -> Self {
        self.flare = Some(flare);
        self
    }

    /// Wire `tests/fake-flare` backed by `FAKE_FLARE_STATE` under `dir/cluster` and spawn
    /// `crate::metrics::supervise` on the test runtime.
    fn supervised_cluster(mut self, extra: &[(&str, &str)]) -> Self {
        self.cluster_env = Some(
            extra
                .iter()
                .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
                .collect(),
        );
        self
    }

    fn recorded_metrics(mut self) -> Self {
        self.recorded_metrics = true;
        self
    }

    fn store(mut self, store: Arc<Store>) -> Self {
        self.store = Some(store);
        self
    }

    fn flare_version(mut self, version: impl Into<String>) -> Self {
        self.flare_version = Some(version.into());
        self
    }

    fn scoped_key(mut self, name: &str, scope: KeyScope) -> Self {
        self.scoped_keys.push((name.to_owned(), scope));
        self
    }

    /// Create standard `"read"` (`Read`), `"control"` (`Control`), and `"admin"` (`Admin`) keys.
    fn with_rbac_keys(self) -> Self {
        self.scoped_key("read", KeyScope::Read)
            .scoped_key("control", KeyScope::Control)
            .scoped_key("admin", KeyScope::Admin)
    }

    fn restart_hook(mut self, mode: RestartMode, dispatcher: RestartDispatcher) -> Self {
        self.restart_hook = Some((mode, dispatcher));
        self
    }

    fn build(mut self) -> TestApp {
        let owns_dir = self.dir.is_none();
        let dir = match self.dir {
            Some(d) => {
                std::fs::create_dir_all(&d).unwrap();
                d
            }
            None => temp_test_dir(&self.name),
        };
        let state_dir = self.state_dir.unwrap_or_else(|| dir.join("state"));

        let mut keys = Keys::open(&dir).unwrap();
        let mut created_keys = HashMap::new();
        let default_key = if self.scoped_keys.is_empty() {
            if keys.entries().is_empty() {
                let secret = keys.create("aurora").unwrap();
                created_keys.insert("aurora".to_owned(), secret.clone());
                secret
            } else {
                String::new()
            }
        } else {
            let mut last = String::new();
            for (name, scope) in self.scoped_keys {
                let secret = keys.create_with_options(&name, scope, None).unwrap();
                last = secret.clone();
                created_keys.insert(name, secret);
            }
            created_keys.get("admin").cloned().unwrap_or(last)
        };

        let spawn_metrics = self.cluster_env.is_some() && self.flare.is_none();
        let mut metrics_task = None;
        let flare = if let Some(f) = self.flare {
            f
        } else if let Some(extra) = self.cluster_env.take() {
            let mut env = vec![
                (
                    "FAKE_FLARE_STATE".to_owned(),
                    dir.join("cluster").display().to_string(),
                ),
                ("FAKE_FLARE_PERIOD".to_owned(), "0.1".to_owned()),
                ("FAKE_FLARE_LOAD".to_owned(), "0.2".to_owned()),
            ];
            for (k, v) in extra {
                if let Some(existing) = env.iter_mut().find(|(ek, _)| ek == &k) {
                    existing.1 = v;
                } else {
                    env.push((k, v));
                }
            }
            if self.config.start_timeout_seconds == Config::default().start_timeout_seconds {
                self.config.start_timeout_seconds = 20;
            }
            fake_flare(env)
        } else {
            fake_flare(Vec::new())
        };

        let store = if let Some(s) = self.store {
            s
        } else if self.recorded_metrics {
            Arc::new(crate::metrics::tests::recorded())
        } else {
            Arc::new(Store::new())
        };

        if spawn_metrics && !self.recorded_metrics {
            metrics_task = Some(tokio::spawn(crate::metrics::supervise(
                flare.clone(),
                store.clone(),
            )));
        }

        let mut app_raw = App::new(
            self.config,
            flare,
            store,
            keys,
            self.flare_version,
            state_dir.clone(),
        );
        if let Some((mode, dispatcher)) = self.restart_hook {
            app_raw = app_raw.with_restart_hook(mode, dispatcher);
        }
        let app = Arc::new(app_raw);
        let router = router(app.clone());
        TestApp {
            dir,
            owns_dir,
            state_dir,
            app,
            router,
            key: default_key,
            keys: created_keys,
            metrics_task,
        }
    }
}

/// Poll `probe` every `poll` until it returns `Some(T)` or `timeout` elapses.
async fn wait_for<T, F, Fut>(timeout: Duration, poll: Duration, desc: &str, mut probe: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Option<T>>,
{
    let deadline = Instant::now() + timeout;
    loop {
        if let Some(val) = probe().await {
            return val;
        }
        assert!(
            Instant::now() < deadline,
            "timed out after {timeout:?} waiting for {desc}"
        );
        tokio::time::sleep(poll).await;
    }
}

/// Poll `GET path` every 25 ms until `pred(&body)` returns true, asserting HTTP `200 OK`
/// on every poll and returning the matching JSON.
async fn wait_for_json(
    router: &Router,
    path: &str,
    key: Option<&str>,
    pred: impl Fn(&Value) -> bool,
) -> Value {
    let deadline = Instant::now() + DEFAULT_WAIT_TIMEOUT;
    loop {
        let (status, body) = get_json(router, path, key).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "GET {path} returned {status}: {body}"
        );
        if pred(&body) {
            return body;
        }
        assert!(
            Instant::now() < deadline,
            "timed out waiting for {path}; last body: {body}"
        );
        tokio::time::sleep(DEFAULT_POLL_INTERVAL).await;
    }
}

/// An app over the recorded metrics and the fake `flare` that replays the recorded
/// listings, with one key.
fn app(name: &str, public_host: Option<&str>) -> TestApp {
    TestApp::builder(&format!("api-{name}"))
        .with_config(|c| c.public_host = public_host.map(str::to_owned))
        .recorded_metrics()
        .flare_version("flare fake")
        .build()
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
fn cluster_app(name: &str, extra: &[(&str, &str)], pre_start: &[&str]) -> TestApp {
    let mut all_extra = vec![("FAKE_FLARE_LOAD", "0.4")];
    all_extra.extend_from_slice(extra);
    TestApp::builder(&format!("control-{name}"))
        .supervised_cluster(&all_extra)
        .with_config(|c| {
            c.pre_start = pre_start.iter().map(|word| (*word).to_owned()).collect();
        })
        .build()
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
    wait_for_json(router, "/api/operation", Some(key), |body| {
        body["operation"]["state"] != "running"
    })
    .await["operation"]
        .clone()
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

async fn delete_json(router: &Router, path: &str, key: &str) -> (StatusCode, Value) {
    let request = axum::http::Request::builder()
        .method("DELETE")
        .uri(path)
        .header("authorization", format!("Bearer {key}"))
        .body(Body::empty())
        .unwrap();
    let response = router.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}
