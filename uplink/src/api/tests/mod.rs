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

/// An app over the recorded metrics and the fake `flare` that replays the recorded
/// listings, with one key. Returns the app's router and the key's secret.
fn app(name: &str, public_host: Option<&str>) -> (Router, String) {
    let directory = std::env::temp_dir().join(format!("chaldea-api-{name}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&directory);
    let mut keys = Keys::open(&directory).unwrap();
    let secret = keys.create("test").unwrap();
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        Vec::new(),
    );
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
    let flare = Flare::cli(
        PathBuf::from(concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fake-flare")),
        Some("sparks".into()),
        environment,
    );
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
