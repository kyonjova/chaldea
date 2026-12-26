use super::*;
use crate::config::Config;
use crate::flare::{Counters, Flare, Sample, SampleGroup, SampleNode};
use crate::keys::Keys;
use crate::metrics::Store;
use crate::prom::{FlareDetail, ModelMetadata};
use http_body_util::BodyExt;
use std::sync::atomic::{AtomicU64, Ordering};
use tower::ServiceExt;

static NEXT_TEST_DIR: AtomicU64 = AtomicU64::new(0);

fn make_test_app(name: &str, openai_cfg: OpenAiRouterConfig) -> (Arc<App>, std::path::PathBuf) {
    let id = NEXT_TEST_DIR.fetch_add(1, Ordering::Relaxed);
    let dir =
        std::env::temp_dir().join(format!("chaldea-openai-{name}-{}-{id}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let mut keys = Keys::open(&dir).unwrap();
    let _admin_secret = keys.create("admin").unwrap();
    let state_dir = dir.join("state");
    std::fs::create_dir_all(&state_dir).unwrap();
    let cfg = Config {
        flare: std::path::PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("tests/fake-flare"),
        openai: openai_cfg,
        ..Config::default()
    };
    let store = Arc::new(Store::new());
    let flare = Flare::cli(cfg.flare.clone(), None, Vec::new());
    let app = Arc::new(App::new(cfg, flare, store, keys, None, state_dir));
    (app, dir)
}

fn make_sample_group(
    group: &str,
    launch: &str,
    model: &str,
    active: u64,
    pending: u64,
) -> SampleGroup {
    SampleGroup {
        id: launch.into(),
        name: group.into(),
        rank: 0,
        running: true,
        sleeping: false,
        sleep_level: None,
        exit: None,
        uptime_seconds: 60,
        metrics_at: Some(1_796_785_000_000),
        metrics: Some(Counters {
            active,
            pending,
            completed: 10,
            ..Counters::default()
        }),
        model: Some(model.into()),
    }
}

fn seed_serving_group(
    store: &Store,
    group: &str,
    model: &str,
    url: &str,
    active: u64,
    pending: u64,
) {
    let launch = format!("{group}-20261208-0001");
    let sample = Sample {
        cluster: "sparks".into(),
        at: 1_796_785_000_000,
        nodes: vec![SampleNode {
            name: "spark-0".into(),
            reachable: true,
            error: None,
            gpus: vec![],
            groups: vec![make_sample_group(group, &launch, model, active, pending)],
            agent: None,
        }],
    };
    store.ingest(&sample);
    store.set_group_detail(
        group,
        &launch,
        FlareDetail {
            url: url.into(),
            model: ModelMetadata {
                id: model.into(),
                max_model_len: Some(131_072),
                max_concurrency: Some(8),
                prefill_chunk_size: Some(4096),
                ..ModelMetadata::default()
            },
            ..FlareDetail::default()
        },
    );
}

mod audio;
mod continuations;
mod hotswap;
mod idle;
mod responses;
mod routing;
mod tokenize;
mod videos;
