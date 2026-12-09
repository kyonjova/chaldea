//! Native HyperFlare Orbit encrypted wire-protocol client (protocol v7 with v6 fallback).
//!
//! Speaks the mutually authenticated X25519 + Ed25519 + HKDF-SHA256 + ChaCha20-Poly1305 Orbit
//! session protocol directly to every node in `~/.config/flare/orbit.toml` for read operations
//! (`ls`, `status`, `cores`, `metrics_once`, and persistent 1 Hz `watch`), allowing Uplink to
//! run against stock upstream HyperFlare without needing `--json` CLI patches. Control
//! commands (`run --name --detach`, `stop`, `attach`) continue to use stock `flare orbit`.
//!
//! Protocol handshake and framing derived from HyperFlare (`flare-cli/src/orbit/session.rs`)
//! and `astrolabe` (`src/discovery/orbit.rs`),
//! Copyright (c) 2026 NVIDIA CORPORATION & AFFILIATES, Apache-2.0
//! (see `THIRD_PARTY_LICENSES/APACHE-2.0.txt`).
//! Modified for `chaldea`: added protocol v7/v6 negotiation, `FRAME_STATUS` (`Ls`/`Status`/
//! `Cores`) synthesis with `orbit.toml` saved groups, persistent per-node 1 Hz `METRICS`
//! sessions, and async Tokio integration.

use std::collections::BTreeMap;
use std::fs;
use std::io::{Read, Write};
use std::net::{TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use ring::aead::{self, Aad, LessSafeKey, Nonce, UnboundKey};
use ring::agreement::{self, EphemeralPrivateKey, X25519};
use ring::digest::{Context as ShaContext, SHA256};
use ring::hkdf;
use ring::signature::{ED25519, Ed25519KeyPair, KeyPair, UnparsedPublicKey};
use serde::Deserialize;

use crate::flare::{
    CoreEntry, Cores, CoresNode, FlareError, Gpu, Ls, LsNode, Run, Sample, SampleGroup,
    SampleNode, Saved, Status, StatusNode,
};
use crate::metrics::Store;

const MAGIC: &[u8; 8] = b"FLAREFLT";
const DEFAULT_VERSIONS: &[u32] = &[7, 6];
const RECORD_LIMIT: usize = 65535;
const TAG_LEN: usize = 16;
const RECORD_PLAINTEXT: usize = RECORD_LIMIT - TAG_LEN;
const HEADER_LEN: usize = 9;
const FRAME_OK: u8 = 1;
const FRAME_ERROR: u8 = 2;
const FRAME_HELLO: u8 = 3;
const FRAME_STATUS: u8 = 12;
const FRAME_METRICS: u8 = 18;
const IO_TIMEOUT: Duration = Duration::from_secs(4);
const MAX_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(serde::Serialize, Deserialize)]
struct OrbitHello {
    version: u32,
    kind: String,
    name: String,
    public_key: String,
    controllers_revision: u64,
    #[serde(default)]
    free_bytes: u64,
    #[serde(default)]
    download_progress: bool,
    #[serde(default)]
    roce_hairpin: bool,
}

#[derive(Clone, Debug)]
pub struct OrbitWire {
    pub orbit_config: Option<PathBuf>,
    pub controller_key: Option<PathBuf>,
    pub cluster: Option<String>,
    pub protocol_version: Option<u32>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct OrbitFile {
    #[serde(default)]
    node: Vec<OrbitNode>,
    #[serde(default)]
    cluster: BTreeMap<String, OrbitCluster>,
    #[serde(default)]
    group: Vec<OrbitGroupSpec>,
}

#[derive(Clone, Debug, Deserialize)]
struct OrbitNode {
    name: String,
    public_key: String,
    address: String,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct OrbitCluster {
    #[serde(default)]
    nodes: Vec<String>,
}

#[derive(Clone, Debug, Default, Deserialize)]
struct OrbitGroupSpec {
    name: String,
    #[serde(default, alias = "package")]
    core: String,
    #[serde(default)]
    serving: Vec<String>,
    #[serde(default)]
    rank_zero: Vec<String>,
    #[serde(default)]
    nodes: Vec<String>,
}

#[derive(Default, Deserialize)]
struct AgentStatusReply {
    #[serde(default)]
    free_bytes: Option<u64>,
    #[serde(default)]
    groups: Vec<Run>,
    #[serde(default, alias = "packages")]
    cores: Vec<CoreEntry>,
}

#[derive(Default, Deserialize)]
struct AgentMetricsReply {
    #[serde(default)]
    gpus: Vec<Gpu>,
    #[serde(default)]
    groups: Vec<SampleGroup>,
}

type NodeStatusResults = Vec<(OrbitNode, Result<AgentStatusReply, String>)>;

struct LoadedOrbit {
    cluster_name: String,
    nodes: Vec<OrbitNode>,
    groups: Vec<OrbitGroupSpec>,
    controller_seed: [u8; 32],
    versions: Vec<u32>,
}

fn now_millis() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}

fn home_dir() -> PathBuf {
    std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from)
}

impl OrbitWire {
    fn config_path(&self) -> PathBuf {
        self.orbit_config
            .clone()
            .unwrap_or_else(|| home_dir().join(".config/flare/orbit.toml"))
    }

    fn key_path(&self) -> PathBuf {
        self.controller_key
            .clone()
            .unwrap_or_else(|| home_dir().join(".config/flare/orbit/controller.key"))
    }

    /// Whether `orbit.toml` and `controller.key` are present on disk.
    pub fn is_available(&self) -> bool {
        self.config_path().is_file() && self.key_path().is_file()
    }

    fn load(&self) -> Result<LoadedOrbit, FlareError> {
        let cfg_path = self.config_path();
        let key_path = self.key_path();
        let text = fs::read_to_string(&cfg_path)
            .map_err(|e| FlareError(format!("cannot read {}: {e}", cfg_path.display())))?;
        let file: OrbitFile = toml::from_str(&text)
            .map_err(|e| FlareError(format!("invalid {}: {e}", cfg_path.display())))?;
        let key_hex = fs::read_to_string(&key_path)
            .map_err(|e| FlareError(format!("cannot read {}: {e}", key_path.display())))?;
        let controller_seed = unhex32(key_hex.trim())
            .map_err(|e| FlareError(format!("invalid {}: {e}", key_path.display())))?;

        let (cluster_name, nodes) = select_cluster(&file, self.cluster.as_deref())?;
        let versions = match self.protocol_version {
            Some(v) => vec![v],
            None => DEFAULT_VERSIONS.to_vec(),
        };
        Ok(LoadedOrbit {
            cluster_name,
            nodes,
            groups: file.group,
            controller_seed,
            versions,
        })
    }

    pub async fn ls(&self) -> Result<Ls, FlareError> {
        let wire = self.clone();
        tokio::task::spawn_blocking(move || wire.ls_sync())
            .await
            .map_err(|e| FlareError(format!("orbit wire ls task failed: {e}")))?
    }

    pub async fn status(&self) -> Result<Status, FlareError> {
        let wire = self.clone();
        tokio::task::spawn_blocking(move || wire.status_sync())
            .await
            .map_err(|e| FlareError(format!("orbit wire status task failed: {e}")))?
    }

    pub async fn cores(&self) -> Result<Cores, FlareError> {
        let wire = self.clone();
        tokio::task::spawn_blocking(move || wire.cores_sync())
            .await
            .map_err(|e| FlareError(format!("orbit wire cores task failed: {e}")))?
    }

    pub async fn metrics_once(&self) -> Result<Sample, FlareError> {
        let wire = self.clone();
        tokio::task::spawn_blocking(move || wire.metrics_once_sync())
            .await
            .map_err(|e| FlareError(format!("orbit wire metrics task failed: {e}")))?
    }

    /// Run a persistent 1 Hz metrics loop directly over encrypted Orbit sessions until the
    /// config cannot be loaded (returns `(delivered_samples, reason)`).
    pub async fn watch_once(&self, store: &Arc<Store>) -> (u64, String) {
        let loaded = match self.load() {
            Ok(l) => l,
            Err(e) => return (0, e.0),
        };
        let wire = self.clone();
        let store = store.clone();
        let mut sessions: BTreeMap<String, Option<OrbitSession>> = loaded
            .nodes
            .iter()
            .map(|n| (n.name.clone(), None))
            .collect();
        let mut delivered = 0u64;

        loop {
            let loaded = match wire.load() {
                Ok(l) => l,
                Err(e) => return (delivered, e.0),
            };
            let current_sessions = std::mem::take(&mut sessions);
            let res = tokio::task::spawn_blocking(move || {
                poll_metrics_persistent(&loaded, current_sessions)
            })
            .await;
            match res {
                Ok((sample, next_sessions)) => {
                    sessions = next_sessions;
                    store.ingest(&sample);
                    delivered += 1;
                }
                Err(e) => return (delivered, format!("orbit wire poll task failed: {e}")),
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    fn query_all_status(&self) -> Result<(LoadedOrbit, NodeStatusResults), FlareError> {
        let loaded = self.load()?;
        let results: Vec<_> = std::thread::scope(|scope| {
            let handles: Vec<_> = loaded
                .nodes
                .iter()
                .map(|node| {
                    let seed = loaded.controller_seed;
                    let versions = &loaded.versions;
                    scope.spawn(move || {
                        let reply = query_node_json::<AgentStatusReply>(
                            node,
                            &seed,
                            versions,
                            FRAME_STATUS,
                        );
                        (node.clone(), reply)
                    })
                })
                .collect();
            handles
                .into_iter()
                .zip(loaded.nodes.iter())
                .map(|(h, node)| {
                    h.join().unwrap_or_else(|_| {
                        (node.clone(), Err("orbit status worker panicked".to_owned()))
                    })
                })
                .collect()
        });
        Ok((loaded, results))
    }

    fn ls_sync(&self) -> Result<Ls, FlareError> {
        let (loaded, results) = self.query_all_status()?;
        let model_aliases = group_model_map(&loaded.groups);
        let mut nodes = Vec::with_capacity(results.len());
        for (node, res) in results {
            match res {
                Ok(mut reply) => {
                    for run in &mut reply.groups {
                        if run.model.is_none() {
                            run.model = model_aliases.get(&run.name).cloned();
                        }
                    }
                    nodes.push(LsNode {
                        name: node.name,
                        reachable: true,
                        error: None,
                        groups: reply.groups,
                    });
                }
                Err(err) => nodes.push(LsNode {
                    name: node.name,
                    reachable: false,
                    error: Some(err),
                    groups: Vec::new(),
                }),
            }
        }
        let saved = loaded
            .groups
            .iter()
            .map(|spec| {
                let is_running = nodes
                    .iter()
                    .flat_map(|n| &n.groups)
                    .any(|r| r.running && r.name == spec.name);
                let any_unreachable = nodes.iter().any(|n| {
                    !n.reachable && (spec.nodes.is_empty() || spec.nodes.contains(&n.name))
                });
                let state = if is_running {
                    "running"
                } else if any_unreachable {
                    "unknown"
                } else {
                    "stopped"
                };
                let running_rank0 = nodes.iter().find_map(|n| {
                    n.groups
                        .iter()
                        .any(|r| r.running && r.name == spec.name && r.rank == 0)
                        .then_some(n.name.as_str())
                });
                let rank0_name = running_rank0
                    .or_else(|| spec.nodes.first().map(String::as_str))
                    .or_else(|| loaded.nodes.first().map(|n| n.name.as_str()));
                let port = extract_port(&spec.rank_zero).unwrap_or(8000);
                let url = rank0_name.map(|h| format!("http://{h}:{port}"));
                Saved {
                    name: spec.name.clone(),
                    core: spec.core.clone(),
                    state: state.to_owned(),
                    model: extract_served_model_name(&spec.rank_zero)
                        .or_else(|| extract_served_model_name(&spec.serving)),
                    url,
                    nodes: spec.nodes.clone(),
                }
            })
            .collect();
        Ok(Ls {
            cluster: loaded.cluster_name,
            saved,
            nodes,
        })
    }

    fn status_sync(&self) -> Result<Status, FlareError> {
        let (_, results) = self.query_all_status()?;
        let nodes = results
            .into_iter()
            .map(|(node, res)| StatusNode {
                name: node.name,
                free_bytes: res.ok().and_then(|r| r.free_bytes),
            })
            .collect();
        Ok(Status { nodes })
    }

    fn cores_sync(&self) -> Result<Cores, FlareError> {
        let (loaded, results) = self.query_all_status()?;
        let nodes = results
            .into_iter()
            .map(|(node, res)| match res {
                Ok(reply) => CoresNode {
                    name: node.name,
                    reachable: true,
                    error: None,
                    free_bytes: reply.free_bytes,
                    cores: reply.cores,
                },
                Err(err) => CoresNode {
                    name: node.name,
                    reachable: false,
                    error: Some(err),
                    free_bytes: None,
                    cores: Vec::new(),
                },
            })
            .collect();
        Ok(Cores {
            cluster: loaded.cluster_name,
            nodes,
        })
    }

    fn metrics_once_sync(&self) -> Result<Sample, FlareError> {
        let loaded = self.load()?;
        let (sample, _) = poll_metrics_persistent(&loaded, BTreeMap::new());
        Ok(sample)
    }
}

fn poll_metrics_persistent(
    loaded: &LoadedOrbit,
    mut sessions: BTreeMap<String, Option<OrbitSession>>,
) -> (Sample, BTreeMap<String, Option<OrbitSession>>) {
    let model_aliases = group_model_map(&loaded.groups);
    let pairs: Vec<(OrbitNode, Option<OrbitSession>)> = loaded
        .nodes
        .iter()
        .map(|n| (n.clone(), sessions.remove(&n.name).flatten()))
        .collect();

    let polled: Vec<(SampleNode, Option<OrbitSession>)> = std::thread::scope(|scope| {
        let handles: Vec<_> = pairs
            .into_iter()
            .map(|(node, existing)| {
                let seed = loaded.controller_seed;
                let versions = &loaded.versions;
                let aliases = &model_aliases;
                scope.spawn(move || poll_node_metrics(node, existing, &seed, versions, aliases))
            })
            .collect();
        handles
            .into_iter()
            .zip(loaded.nodes.iter())
            .map(|(h, node)| {
                h.join().unwrap_or_else(|_| {
                    (
                        SampleNode {
                            name: node.name.clone(),
                            reachable: false,
                            error: Some("orbit metrics worker panicked".to_owned()),
                            gpus: Vec::new(),
                            groups: Vec::new(),
                        },
                        None,
                    )
                })
            })
            .collect()
    });

    let mut nodes = Vec::with_capacity(polled.len());
    let mut next_sessions = BTreeMap::new();
    for (sample_node, sess) in polled {
        next_sessions.insert(sample_node.name.clone(), sess);
        nodes.push(sample_node);
    }
    let sample = Sample {
        cluster: loaded.cluster_name.clone(),
        at: now_millis(),
        nodes,
    };
    (sample, next_sessions)
}

fn poll_node_metrics(
    node: OrbitNode,
    mut session: Option<OrbitSession>,
    seed: &[u8; 32],
    versions: &[u32],
    aliases: &BTreeMap<String, String>,
) -> (SampleNode, Option<OrbitSession>) {
    // Try reusing the existing encrypted session first; reconnect once on failure.
    for attempt in 0..2 {
        let reused = session.is_some();
        let mut sess = match session.take() {
            Some(s) => s,
            None => match connect_any_version(&node, seed, versions) {
                Ok(s) => s,
                Err(err) => {
                    return (
                        SampleNode {
                            name: node.name,
                            reachable: false,
                            error: Some(err),
                            gpus: Vec::new(),
                            groups: Vec::new(),
                        },
                        None,
                    );
                }
            },
        };
        match sess.request_json::<AgentMetricsReply>(FRAME_METRICS) {
            Ok(mut reply) => {
                for g in &mut reply.groups {
                    if g.model.is_none() {
                        g.model = aliases.get(&g.name).cloned();
                    }
                }
                return (
                    SampleNode {
                        name: node.name,
                        reachable: true,
                        error: None,
                        gpus: reply.gpus,
                        groups: reply.groups,
                    },
                    Some(sess),
                );
            }
            Err(err) => {
                // Retry once if we reused a stale session; otherwise report error.
                if attempt == 0 && reused {
                    continue;
                }
                return (
                    SampleNode {
                        name: node.name,
                        reachable: false,
                        error: Some(err),
                        gpus: Vec::new(),
                        groups: Vec::new(),
                    },
                    None,
                );
            }
        }
    }
    (
        SampleNode {
            name: node.name,
            reachable: false,
            error: Some("orbit metrics poll failed".into()),
            gpus: Vec::new(),
            groups: Vec::new(),
        },
        None,
    )
}

fn select_cluster(
    file: &OrbitFile,
    requested: Option<&str>,
) -> Result<(String, Vec<OrbitNode>), FlareError> {
    if let Some(name) = requested {
        let cluster = file
            .cluster
            .get(name)
            .ok_or_else(|| FlareError(format!("no cluster named {name} in orbit.toml")))?;
        let nodes = cluster
            .nodes
            .iter()
            .filter_map(|n| file.node.iter().find(|x| &x.name == n).cloned())
            .collect();
        return Ok((name.to_owned(), nodes));
    }
    if file.cluster.len() == 1
        && let Some((name, cluster)) = file.cluster.iter().next()
    {
        let nodes = cluster
            .nodes
            .iter()
            .filter_map(|n| file.node.iter().find(|x| &x.name == n).cloned())
            .collect();
        return Ok((name.clone(), nodes));
    }
    Ok(("orbit".to_owned(), file.node.clone()))
}

fn group_model_map(groups: &[OrbitGroupSpec]) -> BTreeMap<String, String> {
    groups
        .iter()
        .filter_map(|g| {
            extract_served_model_name(&g.rank_zero)
                .or_else(|| extract_served_model_name(&g.serving))
                .map(|m| (g.name.clone(), m))
        })
        .collect()
}

fn extract_served_model_name(args: &[String]) -> Option<String> {
    let mut found = None;
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--served-model-name" && i + 1 < args.len() {
            found = Some(args[i + 1].clone());
            i += 2;
            continue;
        }
        if let Some(val) = args[i].strip_prefix("--served-model-name=") {
            found = Some(val.to_owned());
        }
        i += 1;
    }
    found
}

fn extract_port(args: &[String]) -> Option<u16> {
    let mut found = None;
    for (i, arg) in args.iter().enumerate() {
        if arg == "--port"
            && let Some(p) = args.get(i + 1).and_then(|v| v.parse::<u16>().ok())
        {
            found = Some(p);
        } else if let Some(rest) = arg.strip_prefix("--port=")
            && let Ok(p) = rest.parse::<u16>()
        {
            found = Some(p);
        }
    }
    found
}

fn query_node_json<T: serde::de::DeserializeOwned>(
    node: &OrbitNode,
    seed: &[u8; 32],
    versions: &[u32],
    tag: u8,
) -> Result<T, String> {
    let mut sess = connect_any_version(node, seed, versions)?;
    sess.request_json(tag)
}

fn connect_any_version(
    node: &OrbitNode,
    seed: &[u8; 32],
    versions: &[u32],
) -> Result<OrbitSession, String> {
    let expected_pk = unhex32(&node.public_key).map_err(|e| format!("bad public_key: {e}"))?;
    let mut last_err = "no orbit protocol version configured".to_owned();
    for &version in versions {
        match OrbitSession::connect(&node.address, seed, &expected_pk, version) {
            Ok(sess) => return Ok(sess),
            Err(err) => {
                // Do not retry older protocol versions on DNS/TCP-reachability failure; retrying
                // doubles the connect timeout and can push healthy nodes past the 10s stale mark.
                let network_unreachable =
                    err.starts_with("cannot resolve ") || err.starts_with("cannot reach ");
                last_err = err;
                if network_unreachable {
                    break;
                }
            }
        }
    }
    Err(last_err)
}

struct Len(usize);
impl hkdf::KeyType for Len {
    fn len(&self) -> usize {
        self.0
    }
}

struct Direction {
    key: LessSafeKey,
    counter: u64,
}

impl Direction {
    fn new(key: &[u8]) -> Result<Self, String> {
        Ok(Self {
            key: LessSafeKey::new(
                UnboundKey::new(&aead::CHACHA20_POLY1305, key)
                    .map_err(|_| "bad orbit session key".to_owned())?,
            ),
            counter: 0,
        })
    }

    fn nonce(&mut self) -> Result<Nonce, String> {
        let mut bytes = [0u8; aead::NONCE_LEN];
        bytes[4..].copy_from_slice(&self.counter.to_be_bytes());
        self.counter = self
            .counter
            .checked_add(1)
            .ok_or_else(|| "orbit nonce exhausted".to_owned())?;
        Ok(Nonce::assume_unique_for_key(bytes))
    }

    fn seal(&mut self, plaintext: &[u8]) -> Result<Vec<u8>, String> {
        let mut buf = plaintext.to_vec();
        let nonce = self.nonce()?;
        self.key
            .seal_in_place_append_tag(nonce, Aad::empty(), &mut buf)
            .map_err(|_| "orbit seal failed".to_owned())?;
        Ok(buf)
    }

    fn open(&mut self, mut ciphertext: Vec<u8>) -> Result<Vec<u8>, String> {
        let nonce = self.nonce()?;
        let len = self
            .key
            .open_in_place(nonce, Aad::empty(), &mut ciphertext)
            .map_err(|_| "orbit open failed".to_owned())?
            .len();
        ciphertext.truncate(len);
        Ok(ciphertext)
    }
}

struct OrbitSession {
    stream: TcpStream,
    send: Direction,
    receive: Direction,
}

impl OrbitSession {
    fn connect(
        address: &str,
        controller_seed: &[u8; 32],
        expected_node_pk: &[u8; 32],
        protocol_version: u32,
    ) -> Result<Self, String> {
        let sock = address
            .to_socket_addrs()
            .map_err(|e| format!("cannot resolve {address}: {e}"))?
            .next()
            .ok_or_else(|| format!("cannot resolve {address}"))?;
        let mut stream = TcpStream::connect_timeout(&sock, IO_TIMEOUT)
            .map_err(|e| format!("cannot reach {address}: {e}"))?;
        stream.set_nodelay(true).map_err(|e| e.to_string())?;
        stream
            .set_read_timeout(Some(IO_TIMEOUT))
            .map_err(|e| e.to_string())?;
        stream
            .set_write_timeout(Some(IO_TIMEOUT))
            .map_err(|e| e.to_string())?;

        let keypair = Ed25519KeyPair::from_seed_unchecked(controller_seed)
            .map_err(|_| "invalid controller Ed25519 seed".to_owned())?;
        let rng = ring::rand::SystemRandom::new();
        let ephemeral = EphemeralPrivateKey::generate(&X25519, &rng)
            .map_err(|_| "x25519 entropy failure".to_owned())?;
        let mine = ephemeral
            .compute_public_key()
            .map_err(|_| "bad ephemeral public key".to_owned())?;

        let mut msg1 = Vec::with_capacity(8 + 4 + 32);
        msg1.extend_from_slice(MAGIC);
        msg1.extend_from_slice(&protocol_version.to_le_bytes());
        msg1.extend_from_slice(mine.as_ref());
        stream
            .write_all(&msg1)
            .map_err(|e| format!("handshake write failed: {e}"))?;

        let mut theirs = [0u8; 32];
        stream
            .read_exact(&mut theirs)
            .map_err(|e| format!("handshake read failed (v{protocol_version}): {e}"))?;

        let shared = agreement::agree_ephemeral(
            ephemeral,
            &agreement::UnparsedPublicKey::new(&X25519, &theirs),
            |secret| secret.to_vec(),
        )
        .map_err(|_| "orbit x25519 agreement failed".to_owned())?;

        let ephemerals = sha256_parts(&[&msg1, &theirs]);
        let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, &ephemerals).extract(&shared);
        let mut i2r = [0u8; 32];
        let mut r2i = [0u8; 32];
        prk.expand(&[b"flare-fleet initiator"], Len(32))
            .and_then(|okm| okm.fill(&mut i2r))
            .map_err(|_| "orbit hkdf i2r failed".to_owned())?;
        prk.expand(&[b"flare-fleet responder"], Len(32))
            .and_then(|okm| okm.fill(&mut r2i))
            .map_err(|_| "orbit hkdf r2i failed".to_owned())?;

        let mut send = Direction::new(&i2r)?;
        let mut receive = Direction::new(&r2i)?;

        let record2 = read_record(&mut stream)?;
        let proof2 = receive.open(record2.clone())?;
        if proof2.len() != 96 {
            return Err("malformed responder auth record".to_owned());
        }
        let remote_pk = &proof2[..32];
        if remote_pk != expected_node_pk {
            return Err("orbit node public key mismatch".to_owned());
        }
        let mut auth_msg = Vec::with_capacity(9 + 32 + 32);
        auth_msg.extend_from_slice(b"responder");
        auth_msg.extend_from_slice(&ephemerals);
        auth_msg.extend_from_slice(remote_pk);
        UnparsedPublicKey::new(&ED25519, remote_pk)
            .verify(&auth_msg, &proof2[32..])
            .map_err(|_| "orbit responder signature verification failed".to_owned())?;

        let transcript = sha256_parts(&[&msg1, &theirs, &record2]);
        let my_pk = keypair.public_key().as_ref();
        let mut my_auth = Vec::with_capacity(9 + 32 + 32);
        my_auth.extend_from_slice(b"initiator");
        my_auth.extend_from_slice(&transcript);
        my_auth.extend_from_slice(my_pk);
        let sig = keypair.sign(&my_auth);
        let mut proof3 = Vec::with_capacity(96);
        proof3.extend_from_slice(my_pk);
        proof3.extend_from_slice(sig.as_ref());
        let record3 = send.seal(&proof3)?;
        write_record(&mut stream, &record3)?;

        let mut sess = Self {
            stream,
            send,
            receive,
        };

        // Mandatory Orbit HELLO exchange immediately after the encrypted handshake.
        let my_hello = OrbitHello {
            version: protocol_version,
            kind: "controller".to_owned(),
            name: crate::sys::hostname_short(),
            public_key: hex_lower(my_pk),
            controllers_revision: 0,
            free_bytes: 0,
            download_progress: true,
            roce_hairpin: true,
        };
        let hello_bytes =
            serde_json::to_vec(&my_hello).map_err(|e| format!("cannot encode HELLO: {e}"))?;
        sess.write_frame(FRAME_HELLO, &hello_bytes)?;
        let (hello_tag, hello_body) = sess.read_frame()?;
        if hello_tag == FRAME_ERROR {
            return Err(format!(
                "orbit agent rejected HELLO: {}",
                String::from_utf8_lossy(&hello_body)
            ));
        }
        if hello_tag != FRAME_HELLO {
            return Err(format!(
                "unexpected orbit HELLO reply tag {hello_tag} (expected {FRAME_HELLO})"
            ));
        }
        let peer_hello: OrbitHello = serde_json::from_slice(&hello_body)
            .map_err(|e| format!("invalid orbit HELLO reply: {e}"))?;
        if peer_hello.version != protocol_version {
            return Err(format!(
                "orbit HELLO version mismatch: got {}, expected {protocol_version}",
                peer_hello.version
            ));
        }
        if peer_hello.kind != "node" {
            return Err(format!("unexpected orbit peer kind '{}'", peer_hello.kind));
        }
        if !peer_hello
            .public_key
            .eq_ignore_ascii_case(&hex_lower(expected_node_pk))
        {
            return Err("orbit HELLO public key mismatch".to_owned());
        }

        Ok(sess)
    }

    fn request_json<T: serde::de::DeserializeOwned>(&mut self, tag: u8) -> Result<T, String> {
        self.write_frame(tag, b"{}")?;
        let (reply_tag, body) = self.read_frame()?;
        if reply_tag == FRAME_ERROR {
            return Err(format!(
                "orbit agent error: {}",
                String::from_utf8_lossy(&body)
            ));
        }
        if reply_tag != FRAME_OK {
            return Err(format!("unexpected orbit reply tag {reply_tag}"));
        }
        serde_json::from_slice(&body).map_err(|e| format!("invalid orbit JSON reply: {e}"))
    }

    fn write_frame(&mut self, tag: u8, body: &[u8]) -> Result<(), String> {
        let mut first = Vec::with_capacity(HEADER_LEN + body.len().min(RECORD_PLAINTEXT));
        first.push(tag);
        first.extend_from_slice(&(body.len() as u64).to_le_bytes());
        let split = body.len().min(RECORD_PLAINTEXT - HEADER_LEN);
        first.extend_from_slice(&body[..split]);
        let enc = self.send.seal(&first)?;
        write_record(&mut self.stream, &enc)?;
        for chunk in body[split..].chunks(RECORD_PLAINTEXT) {
            let enc = self.send.seal(chunk)?;
            write_record(&mut self.stream, &enc)?;
        }
        self.stream.flush().map_err(|e| e.to_string())?;
        Ok(())
    }

    fn read_frame(&mut self) -> Result<(u8, Vec<u8>), String> {
        let first = self.receive.open(read_record(&mut self.stream)?)?;
        if first.len() < HEADER_LEN {
            return Err("truncated orbit frame header".to_owned());
        }
        let tag = first[0];
        let total = u64::from_le_bytes(first[1..HEADER_LEN].try_into().unwrap()) as usize;
        if total > MAX_FRAME_BYTES {
            return Err("orbit frame exceeds safety limit".to_owned());
        }
        let mut body = Vec::with_capacity(total);
        body.extend_from_slice(&first[HEADER_LEN..]);
        while body.len() < total {
            let chunk = self.receive.open(read_record(&mut self.stream)?)?;
            body.extend_from_slice(&chunk);
        }
        body.truncate(total);
        Ok((tag, body))
    }
}

fn write_record(stream: &mut TcpStream, ciphertext: &[u8]) -> Result<(), String> {
    stream
        .write_all(&(ciphertext.len() as u16).to_be_bytes())
        .and_then(|_| stream.write_all(ciphertext))
        .map_err(|e| format!("record write failed: {e}"))
}

fn read_record(stream: &mut TcpStream) -> Result<Vec<u8>, String> {
    let mut len_buf = [0u8; 2];
    stream
        .read_exact(&mut len_buf)
        .map_err(|e| format!("record read failed: {e}"))?;
    let mut buf = vec![0u8; u16::from_be_bytes(len_buf) as usize];
    stream
        .read_exact(&mut buf)
        .map_err(|e| format!("record read failed: {e}"))?;
    Ok(buf)
}

fn sha256_parts(parts: &[&[u8]]) -> [u8; 32] {
    let mut ctx = ShaContext::new(&SHA256);
    for p in parts {
        ctx.update(p);
    }
    ctx.finish().as_ref().try_into().unwrap()
}

fn hex_lower(bytes: &[u8]) -> String {
    let mut s = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        use std::fmt::Write as _;
        let _ = write!(&mut s, "{b:02x}");
    }
    s
}

fn unhex32(text: &str) -> Result<[u8; 32], String> {
    if text.len() != 64 || !text.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(format!("expected 64 ASCII hex chars, got len {}", text.len()));
    }
    let mut out = [0u8; 32];
    for i in 0..32 {
        out[i] = u8::from_str_radix(&text[i * 2..i * 2 + 2], 16)
            .map_err(|e| format!("bad hex: {e}"))?;
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    fn hex_bytes(b: &[u8]) -> String {
        b.iter().map(|x| format!("{x:02x}")).collect()
    }

    /// Minimal encrypted Orbit responder speaking `expected_version` for end-to-end wire tests.
    fn spawn_mock_agent(
        expected_version: u32,
        node_seed: [u8; 32],
        controller_pk: [u8; 32],
        accepts: usize,
    ) -> std::net::SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        std::thread::spawn(move || {
            let node_kp = Ed25519KeyPair::from_seed_unchecked(&node_seed).unwrap();
            for _ in 0..accepts {
                let Ok((mut stream, _)) = listener.accept() else {
                    break;
                };
                let mut msg1 = [0u8; 44];
                if stream.read_exact(&mut msg1).is_err() {
                    continue;
                }
                if &msg1[..8] != MAGIC {
                    continue;
                }
                let ver = u32::from_le_bytes(msg1[8..12].try_into().unwrap());
                if ver != expected_version {
                    // Reject mismatched protocol version by closing connection.
                    continue;
                }
                let peer_eph = &msg1[12..44];
                let rng = ring::rand::SystemRandom::new();
                let my_eph = EphemeralPrivateKey::generate(&X25519, &rng).unwrap();
                let my_pub = my_eph.compute_public_key().unwrap();
                stream.write_all(my_pub.as_ref()).unwrap();

                let shared = agreement::agree_ephemeral(
                    my_eph,
                    &agreement::UnparsedPublicKey::new(&X25519, peer_eph),
                    |s| s.to_vec(),
                )
                .unwrap();
                let ephemerals = sha256_parts(&[&msg1, my_pub.as_ref()]);
                let prk = hkdf::Salt::new(hkdf::HKDF_SHA256, &ephemerals).extract(&shared);
                let mut i2r = [0u8; 32];
                let mut r2i = [0u8; 32];
                prk.expand(&[b"flare-fleet initiator"], Len(32))
                    .unwrap()
                    .fill(&mut i2r)
                    .unwrap();
                prk.expand(&[b"flare-fleet responder"], Len(32))
                    .unwrap()
                    .fill(&mut r2i)
                    .unwrap();
                let mut recv = Direction::new(&i2r).unwrap();
                let mut send = Direction::new(&r2i).unwrap();

                let npk = node_kp.public_key().as_ref();
                let auth_msg = [b"responder".as_slice(), &ephemerals, npk].concat();
                let sig = node_kp.sign(&auth_msg);
                let proof2 = [npk, sig.as_ref()].concat();
                let record2 = send.seal(&proof2).unwrap();
                write_record(&mut stream, &record2).unwrap();

                let record3 = read_record(&mut stream).unwrap();
                let proof3 = recv.open(record3).unwrap();
                assert_eq!(&proof3[..32], &controller_pk);
                let transcript = sha256_parts(&[&msg1, my_pub.as_ref(), &record2]);
                let c_auth = [b"initiator".as_slice(), &transcript, &proof3[..32]].concat();
                UnparsedPublicKey::new(&ED25519, &proof3[..32])
                    .verify(&c_auth, &proof3[32..])
                    .unwrap();

                // Enforce mandatory HELLO exchange (matching real HyperFlare agents), then serve frames.
                let mut sess = OrbitSession {
                    stream,
                    send,
                    receive: recv,
                };
                let Ok((hello_tag, hello_body)) = sess.read_frame() else {
                    continue;
                };
                assert_eq!(hello_tag, FRAME_HELLO, "client must send HELLO first");
                let client_hello: OrbitHello = serde_json::from_slice(&hello_body).unwrap();
                assert_eq!(client_hello.version, expected_version);
                assert_eq!(client_hello.kind, "controller");
                let agent_hello = OrbitHello {
                    version: expected_version,
                    kind: "node".to_owned(),
                    name: "spark-0".to_owned(),
                    public_key: hex_bytes(npk),
                    controllers_revision: 1,
                    free_bytes: 1_000_000,
                    download_progress: true,
                    roce_hairpin: true,
                };
                let _ = sess.write_frame(
                    FRAME_HELLO,
                    &serde_json::to_vec(&agent_hello).unwrap(),
                );
                while let Ok((tag, _)) = sess.read_frame() {
                    let reply = match tag {
                        FRAME_STATUS => serde_json::json!({
                            "free_bytes": 1_395_673_260_032u64,
                            "groups": [{
                                "id": "glm53f-20261204T000000Z-abcd",
                                "name": "glm53f",
                                "rank": 0,
                                "running": true,
                                "exit": null,
                                "uptime_seconds": 42
                            }],
                            "cores": [{
                                "name": "core-1",
                                "files": [{"name": "model.safetensors", "size": 1000}],
                                "verified": true,
                                "bytes": 1024
                            }]
                        }),
                        FRAME_METRICS => serde_json::json!({
                            "gpus": [{
                                "index": 0,
                                "name": "NVIDIA GB10",
                                "revision": "gb10",
                                "memory_total": 130_661_068_800u64,
                                "memory_free": 11_186_102_272u64,
                                "utilization": 75,
                                "memory_utilization": 60,
                                "temperature": 59,
                                "clock_mhz": 2340,
                                "group": "glm53f-20261204T000000Z-abcd"
                            }],
                            "groups": [{
                                "id": "glm53f-20261204T000000Z-abcd",
                                "name": "glm53f",
                                "rank": 0,
                                "running": true,
                                "exit": null,
                                "uptime_seconds": 42,
                                "metrics_at": 1795048030000u64,
                                "metrics": {
                                    "prefill_tokens": 5000,
                                    "generated_tokens": 1200,
                                    "active": 1,
                                    "pending": 0,
                                    "completed": 7,
                                    "total_pages": 4096,
                                    "free_pages": 1024,
                                    "cached_pages": 2048,
                                    "page_tokens": 256
                                }
                            }]
                        }),
                        _ => serde_json::json!({}),
                    };
                    let _ = sess.write_frame(FRAME_OK, reply.to_string().as_bytes());
                }
            }
        });
        addr
    }

    #[tokio::test]
    async fn speaks_encrypted_orbit_v7_and_falls_back_to_v6() {
        let controller_seed = [0x11u8; 32];
        let controller_kp = Ed25519KeyPair::from_seed_unchecked(&controller_seed).unwrap();
        let controller_pk: [u8; 32] = controller_kp.public_key().as_ref().try_into().unwrap();

        let node_seed = [0x22u8; 32];
        let node_kp = Ed25519KeyPair::from_seed_unchecked(&node_seed).unwrap();
        let node_pk_hex = hex_bytes(node_kp.public_key().as_ref());

        // Agent speaking v6 verifies automatic v7 -> v6 version fallback!
        let addr = spawn_mock_agent(6, node_seed, controller_pk, 10);

        let dir = std::env::temp_dir().join(format!("chaldea-orbit-wire-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let key_path = dir.join("controller.key");
        fs::write(&key_path, hex_bytes(&controller_seed)).unwrap();
        let cfg_path = dir.join("orbit.toml");
        fs::write(
            &cfg_path,
            format!(
                "[[node]]\nname = \"spark-0\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{addr}\"\n\
                 [cluster.sparks]\nnodes = [\"spark-0\"]\n\
                 [[group]]\nname = \"glm53f\"\ncore = \"/cores/glm53f\"\n\
                 serving = [\"--served-model-name\", \"GLM-5.3-Flash\"]\n\
                 rank_zero = [\"--port\", \"7777\"]\n\
                 nodes = [\"spark-0\"]\n"
            ),
        )
        .unwrap();

        let wire = OrbitWire {
            orbit_config: Some(cfg_path),
            controller_key: Some(key_path),
            cluster: Some("sparks".into()),
            protocol_version: None, // tries v7, falls back to v6
        };
        assert!(wire.is_available());

        let ls = wire.ls().await.unwrap();
        assert_eq!(ls.cluster, "sparks");
        assert_eq!(ls.saved.len(), 1);
        assert_eq!(ls.saved[0].state, "running");
        assert_eq!(ls.saved[0].model.as_deref(), Some("GLM-5.3-Flash"));
        assert_eq!(ls.saved[0].url.as_deref(), Some("http://spark-0:7777"));
        assert_eq!(ls.nodes[0].groups[0].model.as_deref(), Some("GLM-5.3-Flash"));

        let status = wire.status().await.unwrap();
        assert_eq!(status.nodes[0].free_bytes, Some(1_395_673_260_032));

        let cores = wire.cores().await.unwrap();
        assert_eq!(cores.nodes[0].cores.len(), 1);
        assert_eq!(cores.nodes[0].cores[0].bytes, 1024);

        let sample = wire.metrics_once().await.unwrap();
        assert_eq!(sample.cluster, "sparks");
        assert_eq!(sample.nodes[0].gpus[0].utilization, Some(75));
        assert_eq!(
            sample.nodes[0].groups[0].model.as_deref(),
            Some("GLM-5.3-Flash")
        );
        assert_eq!(sample.nodes[0].groups[0].metrics.unwrap().active, 1);

        let _ = fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn auto_backend_falls_back_from_stock_cli_to_orbit_wire() {
        use std::os::unix::fs::PermissionsExt;

        let controller_seed = [0x33u8; 32];
        let controller_kp = Ed25519KeyPair::from_seed_unchecked(&controller_seed).unwrap();
        let controller_pk: [u8; 32] = controller_kp.public_key().as_ref().try_into().unwrap();

        let node_seed = [0x44u8; 32];
        let node_kp = Ed25519KeyPair::from_seed_unchecked(&node_seed).unwrap();
        let node_pk_hex = hex_bytes(node_kp.public_key().as_ref());

        // Agent speaking v7 (current upstream HyperFlare main).
        let addr = spawn_mock_agent(7, node_seed, controller_pk, 12);

        let dir = std::env::temp_dir().join(format!("chaldea-orbit-auto-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let key_path = dir.join("controller.key");
        fs::write(&key_path, hex_bytes(&controller_seed)).unwrap();
        let cfg_path = dir.join("orbit.toml");
        fs::write(
            &cfg_path,
            format!(
                "[[node]]\nname = \"spark-0\"\npublic_key = \"{node_pk_hex}\"\naddress = \"{addr}\"\n\
                 [cluster.sparks]\nnodes = [\"spark-0\"]\n\
                 [[group]]\nname = \"glm53f\"\ncore = \"/cores/glm53f\"\n\
                 serving = [\"--served-model-name\", \"GLM-5.3-Flash\"]\n\
                 rank_zero = [\"--port\", \"7777\"]\n\
                 nodes = [\"spark-0\"]\n"
            ),
        )
        .unwrap();

        // Simulate stock upstream `flare` that rejects `--json` and `metrics`.
        let stock_flare = dir.join("stock-flare");
        fs::write(
            &stock_flare,
            "#!/bin/sh\necho 'error: unexpected argument --json' >&2\nexit 2\n",
        )
        .unwrap();
        fs::set_permissions(&stock_flare, fs::Permissions::from_mode(0o755)).unwrap();

        let flare = crate::flare::Flare {
            program: stock_flare,
            cluster: Some("sparks".into()),
            environment: Vec::new(),
            backend: crate::config::OrbitBackend::Auto,
            wire: Some(OrbitWire {
                orbit_config: Some(cfg_path),
                controller_key: Some(key_path),
                cluster: Some("sparks".into()),
                protocol_version: None,
            }),
        };

        let ls = flare.ls().await.unwrap();
        assert_eq!(ls.cluster, "sparks");
        assert_eq!(ls.saved[0].state, "running");
        let status = flare.status().await.unwrap();
        assert_eq!(status.nodes[0].free_bytes, Some(1_395_673_260_032));
        let cores = flare.cores().await.unwrap();
        assert_eq!(cores.nodes[0].cores.len(), 1);
        let one = flare.metrics_once().await.unwrap();
        assert_eq!(one.nodes[0].gpus[0].utilization, Some(75));

        // Verify `metrics::supervise` automatically switches from stock CLI to wire stream.
        let store = Arc::new(Store::new());
        let sup = tokio::spawn(crate::metrics::supervise(flare, store.clone()));
        for _ in 0..40 {
            if store.alive() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(store.alive(), "expected Orbit wire fallback stream to deliver samples");
        assert_eq!(store.live()["cluster"], "sparks");
        sup.abort();
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn wire_primitives_reject_truncated_tampered_and_malformed_inputs() {
        // 1. unhex32 rejects wrong length and non-hex chars.
        assert!(unhex32("").is_err());
        assert!(unhex32(&"a".repeat(63)).is_err());
        assert!(unhex32(&"g".repeat(64)).is_err());
        assert!(unhex32(&"0a".repeat(32)).is_ok());

        // 2. Direction::open rejects short, tampered, and wrong-key ciphertexts.
        let key_a = [0x11u8; 32];
        let key_b = [0x22u8; 32];
        let mut sender = Direction::new(&key_a).unwrap();
        let mut receiver_ok = Direction::new(&key_a).unwrap();
        let mut receiver_wrong = Direction::new(&key_b).unwrap();
        let sealed = sender.seal(b"hello-orbit").unwrap();
        let mut tampered = sealed.clone();
        tampered[0] ^= 0xff;
        assert!(receiver_ok.open(Vec::new()).is_err());
        assert!(receiver_ok.open(vec![1, 2, 3]).is_err());
        assert!(receiver_wrong.open(sealed.clone()).is_err());
        assert!(receiver_ok.open(tampered).is_err());

        // 3. OrbitSession::connect rejects garbage bytes from a rogue TCP endpoint cleanly.
        let rogue = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = rogue.local_addr().unwrap();
        std::thread::spawn(move || {
            if let Ok((mut s, _)) = rogue.accept() {
                let _ = s.write_all(b"not-an-orbit-handshake");
            }
        });
        let err = OrbitSession::connect(
            &addr.to_string(),
            &[0x55u8; 32],
            &[0x66u8; 32],
            7,
        )
        .err()
        .expect("rogue handshake must fail cleanly");
        assert!(!err.is_empty());
    }
}
