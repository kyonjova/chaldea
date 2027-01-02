//! Sticky async `/v1/videos` routing, multi-replica listing, HTTP `Range` content streaming,
//! and active video-job idle protection for HyperFlare video diffusion runtimes.

use serde::Deserialize;

use super::proxy::{
    UpstreamHttpResponse, read_upstream_body_bounded, send_upstream_http, stream_upstream_response,
    strip_headers_for_json_inspect,
};
use super::*;

const MAX_STICKY_VIDEO_ENTRIES: usize = 512;
const STICKY_VIDEO_TTL: Duration = Duration::from_secs(24 * 3600);
/// Grace window after `POST /v1/videos` or a non-terminal status poll during which Chaldea
/// considers the job active even before the next 1s Helios metrics scrape reflects it.
const VIDEO_UNPOLLED_GRACE: Duration = Duration::from_secs(30);
pub(super) const MAX_VIDEO_JSON_BYTES: usize = 2 * 1024 * 1024;
const VIDEO_JSON_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Clone, Debug)]
pub(super) struct StickyVideoEntry {
    pub(super) group: String,
    pub(super) url: String,
    pub(super) recorded_at: Instant,
    pub(super) last_polled_at: Instant,
    pub(super) in_progress: bool,
}

impl StickyVideoEntry {
    fn is_active(&self, now: Instant) -> bool {
        self.in_progress
            && now.saturating_duration_since(self.last_polled_at) < VIDEO_UNPOLLED_GRACE
    }
}

/// Bounded TTL registry mapping async Helios video job IDs (`vid_...`) to their owning rank-0
/// group and upstream URL. Never locked across `.await`.
#[derive(Default)]
pub(super) struct VideoJobRegistry {
    entries: Mutex<HashMap<String, StickyVideoEntry>>,
}

impl VideoJobRegistry {
    fn prune_expired(map: &mut HashMap<String, StickyVideoEntry>, now: Instant) {
        map.retain(|_, v| now.saturating_duration_since(v.recorded_at) < STICKY_VIDEO_TTL);
    }

    pub(super) fn record(&self, id: String, group: String, url: String, in_progress: bool) {
        if !is_valid_video_id(&id) {
            return;
        }
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        Self::prune_expired(&mut map, now);
        if map.len() >= MAX_STICKY_VIDEO_ENTRIES && !map.contains_key(&id) {
            // Evict the least-recently-touched inactive entry first so abandoned hours-old
            // unpolled entries never crowd out a freshly completed clip waiting to be downloaded.
            let victim = map
                .iter()
                .filter(|(_, v)| !v.is_active(now))
                .min_by_key(|(_, v)| v.last_polled_at)
                .or_else(|| map.iter().min_by_key(|(_, v)| v.last_polled_at))
                .map(|(k, _)| k.clone());
            if let Some(k) = victim {
                map.remove(&k);
            }
        }
        let recorded_at = map.get(&id).map_or(now, |prev| prev.recorded_at);
        map.insert(
            id,
            StickyVideoEntry {
                group,
                url,
                recorded_at,
                last_polled_at: now,
                in_progress,
            },
        );
    }

    pub(super) fn lookup(&self, id: &str) -> Option<StickyVideoEntry> {
        let now = Instant::now();
        let mut map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        let expired = map
            .get(id)
            .is_some_and(|v| now.saturating_duration_since(v.recorded_at) >= STICKY_VIDEO_TTL);
        if expired {
            map.remove(id);
            return None;
        }
        map.get(id).cloned()
    }

    pub(super) fn remove(&self, id: &str) {
        self.entries
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(id);
    }

    pub(super) fn active_count_for_group(&self, group: &str) -> u64 {
        let now = Instant::now();
        let map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.values()
            .filter(|v| v.group == group && v.is_active(now))
            .count() as u64
    }

    pub(super) fn active_count_total(&self) -> u64 {
        let now = Instant::now();
        let map = self.entries.lock().unwrap_or_else(|e| e.into_inner());
        map.values().filter(|v| v.is_active(now)).count() as u64
    }

    #[cfg(test)]
    pub(super) fn entries_for_test(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, StickyVideoEntry>> {
        self.entries.lock().unwrap_or_else(|e| e.into_inner())
    }
}

pub(super) fn is_non_terminal_video_status(status: &str) -> bool {
    matches!(status, "queued" | "in_progress")
}

/// Match Helios's strict video ID grammar (`[A-Za-z0-9_-]`, 1..=128 chars) so malformed IDs or
/// traversal segments fail closed at the router with `400 Bad Request`.
pub(super) fn is_valid_video_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 128
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

fn extract_valid_video_id(
    app: &App,
    path_res: Result<AxumPath<String>, PathRejection>,
) -> Result<String, Box<Response>> {
    match path_res {
        Ok(AxumPath(id)) if is_valid_video_id(&id) => Ok(id),
        _ => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            Err(Box::new(openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_video_id",
                "invalid video id",
            )))
        }
    }
}

/// Record a freshly returned `VideoJobRecord` JSON body into the sticky registry if valid.
pub(super) fn record_video_json_response(app: &App, group: &str, url: &str, body: &[u8]) {
    let Ok(val) = serde_json::from_slice::<Value>(body) else {
        return;
    };
    let Some(id) = val.get("id").and_then(Value::as_str) else {
        return;
    };
    let status = val
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or("queued");
    app.openai.video_jobs.record(
        id.to_owned(),
        group.to_owned(),
        url.to_owned(),
        is_non_terminal_video_status(status),
    );
}

fn collect_video_targets(app: &App) -> Vec<RouteTarget> {
    let mut seen_urls = BTreeSet::new();
    collect_targets(app)
        .into_iter()
        .filter(|t| {
            t.model_meta
                .as_ref()
                .is_some_and(ModelMetadata::produces_video)
        })
        .filter(|t| seen_urls.insert(t.url.clone()))
        .collect()
}

/// Build a buffered Axum response from a completed upstream HTTP response and its body bytes.
pub(super) fn build_buffered_response(
    status: StatusCode,
    headers: Vec<(HeaderName, HeaderValue)>,
    group: &str,
    body: Vec<u8>,
) -> Response {
    let mut builder = Response::builder().status(status);
    for (k, v) in headers {
        builder = builder.header(k, v);
    }
    builder = builder.header(header::CONTENT_LENGTH, body.len().to_string());
    if let Ok(hv) = HeaderValue::from_str(group) {
        builder = builder.header(chaldea_prism::headers::HEADER_CHALDEA_GROUP, hv);
    }
    builder.body(Body::from(body)).unwrap_or_else(|_| {
        openai_error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "server_error",
            "response_build_failed",
            "Failed to build upstream response",
        )
    })
}

async fn fetch_json_from_target(
    app: &App,
    target: &RouteTarget,
    method: &Method,
    path_and_query: &str,
    req_headers: &HeaderMap,
    inflight_guard: InflightGuard,
) -> Result<
    (
        StatusCode,
        Vec<(HeaderName, HeaderValue)>,
        Vec<u8>,
        InflightGuard,
    ),
    StatusCode,
> {
    let clean_headers = strip_headers_for_json_inspect(req_headers);
    let fut = async {
        let (upstream, inflight_guard) = match send_upstream_http(
            app,
            &target.url,
            &target.group,
            method,
            path_and_query,
            &clean_headers,
            &[],
            false,
            inflight_guard,
        )
        .await
        {
            Ok(pair) => pair,
            Err(err_resp) => return Err(err_resp.status()),
        };
        let status = upstream.status;
        let headers = upstream.headers.clone();
        match read_upstream_body_bounded(upstream, MAX_VIDEO_JSON_BYTES).await {
            Ok(bytes) => Ok((status, headers, bytes, inflight_guard)),
            Err(_) => Err(StatusCode::BAD_GATEWAY),
        }
    };
    match tokio::time::timeout(VIDEO_JSON_TIMEOUT, fut).await {
        Ok(res) => res,
        Err(_) => Err(StatusCode::GATEWAY_TIMEOUT),
    }
}

/// Order live targets to check for `id`, putting the sticky owner first (including newly-started
/// or auxiliary targets whose `model_meta` is still `None` before the next `/v1/models` scrape),
/// followed by all remaining live video-capable targets.
fn ordered_candidates_for_id(app: &App, id: &str) -> (Vec<RouteTarget>, Option<StickyVideoEntry>) {
    let all_live = collect_targets(app);
    let sticky = app.openai.video_jobs.lookup(id);
    let mut ordered = Vec::new();
    let mut seen_urls = BTreeSet::new();

    if let Some(ref entry) = sticky {
        let sticky_match = all_live
            .iter()
            .find(|t| {
                t.group == entry.group
                    && t.url == entry.url
                    && t.model_meta
                        .as_ref()
                        .is_none_or(ModelMetadata::produces_video)
            })
            .or_else(|| {
                all_live.iter().find(|t| {
                    t.group == entry.group
                        && t.model_meta
                            .as_ref()
                            .is_none_or(ModelMetadata::produces_video)
                })
            });
        if let Some(t) = sticky_match
            && seen_urls.insert(t.url.clone())
        {
            ordered.push(t.clone());
        }
    }

    for t in all_live {
        if t.model_meta
            .as_ref()
            .is_some_and(ModelMetadata::produces_video)
            && seen_urls.insert(t.url.clone())
        {
            ordered.push(t);
        }
    }
    (ordered, sticky)
}

enum VideoProbeOutcome {
    Found {
        target: RouteTarget,
        status: StatusCode,
        headers: Vec<(HeaderName, HeaderValue)>,
        bytes: Vec<u8>,
    },
    OtherStatus {
        target: RouteTarget,
        status: StatusCode,
        headers: Vec<(HeaderName, HeaderValue)>,
        bytes: Vec<u8>,
    },
    NotFound {
        sticky: Option<StickyVideoEntry>,
    },
    UpstreamUnreachable,
}

async fn probe_video_json_by_id(
    app: &App,
    method: &Method,
    id: &str,
    headers: &HeaderMap,
) -> VideoProbeOutcome {
    let (candidates, sticky) = ordered_candidates_for_id(app, id);
    if candidates.is_empty() {
        return VideoProbeOutcome::NotFound { sticky };
    }
    let mut active_guard: Option<InflightGuard> =
        Some(app.openai.acquire_inflight(&candidates[0].group));
    let path = format!("/v1/videos/{id}");
    let mut had_upstream_error = false;
    for (idx, target) in candidates.into_iter().enumerate() {
        let candidate_guard = if idx == 0 {
            active_guard
                .take()
                .unwrap_or_else(|| app.openai.acquire_inflight(&target.group))
        } else {
            let next_guard = app.openai.acquire_inflight(&target.group);
            drop(active_guard.take());
            next_guard
        };
        match fetch_json_from_target(app, &target, method, &path, headers, candidate_guard).await {
            Ok((status, resp_headers, bytes, _guard)) if status.is_success() => {
                return VideoProbeOutcome::Found {
                    target,
                    status,
                    headers: resp_headers,
                    bytes,
                };
            }
            Ok((StatusCode::NOT_FOUND, _, _, guard)) => {
                active_guard = Some(guard);
                continue;
            }
            Ok((status, resp_headers, bytes, _guard)) => {
                return VideoProbeOutcome::OtherStatus {
                    target,
                    status,
                    headers: resp_headers,
                    bytes,
                };
            }
            Err(_) => {
                had_upstream_error = true;
            }
        }
    }
    if had_upstream_error {
        VideoProbeOutcome::UpstreamUnreachable
    } else {
        VideoProbeOutcome::NotFound { sticky }
    }
}

fn video_not_found(id: &str, sticky: Option<&StickyVideoEntry>) -> Response {
    let msg = match sticky {
        Some(entry) => format!(
            "Video '{id}' not found (owning group '{}' is no longer serving or the clip expired)",
            entry.group
        ),
        None => format!("Video '{id}' not found on any active video-capable model"),
    };
    openai_error(
        StatusCode::NOT_FOUND,
        "invalid_request_error",
        "video_not_found",
        msg,
    )
}

#[derive(Debug, Default, Deserialize)]
pub(super) struct VideoListQuery {
    #[serde(default)]
    limit: Option<usize>,
    #[serde(default)]
    order: Option<String>,
    #[serde(default)]
    after: Option<String>,
}

/// `GET /v1/videos` — merge video job lists across all active video-capable rank-0 endpoints,
/// supporting OpenAI `order` (`asc`|`desc`), `after` cursor, and `limit` pagination.
pub(super) async fn list_videos(
    State(app): State<Arc<App>>,
    headers: HeaderMap,
    query_res: Result<Query<VideoListQuery>, QueryRejection>,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

    if let Err(msg) = chaldea_prism::headers::single_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_content_type",
            msg,
        );
    }

    let Query(query) = match query_res {
        Ok(q) => q,
        Err(rej) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_query",
                rej.body_text(),
            );
        }
    };

    let order_asc = match query
        .order
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        None => false,
        Some(o) if o.eq_ignore_ascii_case("desc") => false,
        Some(o) if o.eq_ignore_ascii_case("asc") => true,
        Some(other) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_REQUEST,
                "invalid_request_error",
                "invalid_order",
                format!("Invalid order '{other}' (expected 'asc' or 'desc')"),
            );
        }
    };
    if let Some(lim) = query.limit
        && lim == 0
    {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_limit",
            "limit must be at least 1",
        );
    }
    let after_cursor = query
        .after
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty());
    if let Some(after) = after_cursor
        && !is_valid_video_id(after)
    {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_video_id",
            "invalid 'after' video id",
        );
    }

    let targets = collect_video_targets(&app);
    if targets.is_empty() {
        if let Some(after) = after_cursor {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return video_not_found(after, None);
        }
        let body = json!({
            "object": "list",
            "data": [],
            "first_id": Value::Null,
            "last_id": Value::Null,
            "has_more": false,
        })
        .to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }

    let empty_headers = HeaderMap::new();
    let order_str = if order_asc { "asc" } else { "desc" };
    let cap = query.limit.map(|l| l.min(100));

    // Single active video-capable replica: forward validated pagination parameters directly so
    // deep histories (> default page size) and `has_more` are honored verbatim.
    if targets.len() == 1 {
        let target = &targets[0];
        let inflight_guard = app.openai.acquire_inflight(&target.group);
        let mut qparts: Vec<String> = Vec::new();
        if let Some(lim) = cap {
            qparts.push(format!("limit={lim}"));
        }
        if query.order.as_deref().is_some_and(|s| !s.trim().is_empty()) {
            qparts.push(format!("order={order_str}"));
        }
        if let Some(after) = after_cursor {
            qparts.push(format!("after={after}"));
        }
        let pq = if qparts.is_empty() {
            "/v1/videos".to_owned()
        } else {
            format!("/v1/videos?{}", qparts.join("&"))
        };
        let Ok((status, _, bytes, _guard)) = fetch_json_from_target(
            &app,
            target,
            &Method::GET,
            &pq,
            &empty_headers,
            inflight_guard,
        )
        .await
        else {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_unreachable",
                "Failed to query /v1/videos from active video-capable endpoint",
            );
        };
        if status == StatusCode::NOT_FOUND
            && let Some(after) = after_cursor
        {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return video_not_found(after, None);
        }
        if !status.is_success() {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return (status, [(header::CONTENT_TYPE, "application/json")], bytes).into_response();
        }
        let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) else {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "invalid_upstream_response",
                "Active video-capable endpoint returned non-JSON /v1/videos payload",
            );
        };
        let Some(items) = parsed.get("data").and_then(Value::as_array) else {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "invalid_upstream_response",
                "Active video-capable endpoint omitted 'data' array on /v1/videos",
            );
        };
        let upstream_has_more = parsed
            .get("has_more")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        app.store.touch_group_activity(&target.group);
        let mut rows: Vec<(String, u64, Value)> = Vec::with_capacity(items.len());
        for item in items {
            let Some(id) = item.get("id").and_then(Value::as_str) else {
                continue;
            };
            let status_s = item
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("completed");
            let created_at = item.get("created_at").and_then(Value::as_u64).unwrap_or(0);
            app.openai.video_jobs.record(
                id.to_owned(),
                target.group.clone(),
                target.url.clone(),
                is_non_terminal_video_status(status_s),
            );
            rows.push((id.to_owned(), created_at, item.clone()));
        }
        if order_asc {
            rows.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
        } else {
            rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
        }
        if let Some(after) = after_cursor
            && let Some(pos) = rows.iter().position(|(id, _, _)| id == after)
        {
            // Fallback when an upstream ignores `after` and returns the unfiltered list.
            rows.drain(..=pos);
        }
        let mut truncated = false;
        if let Some(lim) = cap
            && rows.len() > lim
        {
            rows.truncate(lim);
            truncated = true;
        }
        let has_more = truncated || upstream_has_more;
        let first_id = rows.first().map(|(id, _, _)| id.clone());
        let last_id = rows.last().map(|(id, _, _)| id.clone());
        let data: Vec<Value> = rows.into_iter().map(|(_, _, val)| val).collect();
        let body = json!({
            "object": "list",
            "data": data,
            "first_id": first_id,
            "last_id": last_id,
            "has_more": has_more,
        })
        .to_string();
        return (
            StatusCode::OK,
            [(header::CONTENT_TYPE, "application/json")],
            body,
        )
            .into_response();
    }

    // Multiple active replicas: query each with `?limit=100&order=<order>` and paginate up to
    // MAX_UPSTREAM_VIDEO_PAGES per replica when walking deeper cursors, capping memory & latency.
    const MAX_UPSTREAM_VIDEO_PAGES: usize = 5;
    let effective_cap = cap.unwrap_or(100);
    let guarded_targets: Vec<(RouteTarget, InflightGuard)> = targets
        .into_iter()
        .map(|target| {
            let guard = app.openai.acquire_inflight(&target.group);
            (target, guard)
        })
        .collect();
    let futs = guarded_targets.into_iter().map(|(target, initial_guard)| {
        let app_ref = &app;
        let hdrs = &empty_headers;
        let want_cursor = after_cursor.map(str::to_owned);
        async move {
            let mut collected: Vec<Value> = Vec::new();
            let mut seen_ids: std::collections::HashSet<String> = std::collections::HashSet::new();
            let mut cursor: Option<String> = None;
            let mut ok = false;
            let mut replica_has_more = false;
            let mut found_after = false;
            let mut collected_after = 0usize;
            let mut guard = Some(initial_guard);

            for _page in 0..MAX_UPSTREAM_VIDEO_PAGES {
                let pq = match cursor.as_deref() {
                    Some(c) => format!("/v1/videos?limit=100&order={order_str}&after={c}"),
                    None => format!("/v1/videos?limit=100&order={order_str}"),
                };
                let page_guard = guard
                    .take()
                    .unwrap_or_else(|| app_ref.openai.acquire_inflight(&target.group));
                let Ok((status, _, bytes, returned_guard)) =
                    fetch_json_from_target(app_ref, &target, &Method::GET, &pq, hdrs, page_guard)
                        .await
                else {
                    break;
                };
                guard = Some(returned_guard);
                if !status.is_success() {
                    break;
                }
                let Ok(parsed) = serde_json::from_slice::<Value>(&bytes) else {
                    break;
                };
                let Some(items) = parsed.get("data").and_then(Value::as_array) else {
                    break;
                };
                ok = true;
                let page_has_more = parsed
                    .get("has_more")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let mut added_any = false;
                let mut page_last_id: Option<String> = None;
                for item in items {
                    if let Some(id) = item.get("id").and_then(Value::as_str) {
                        page_last_id = Some(id.to_owned());
                        let is_new = seen_ids.insert(id.to_owned());
                        if is_new {
                            if found_after {
                                collected_after += 1;
                            }
                            collected.push(item.clone());
                            added_any = true;
                        }
                        if want_cursor.as_deref() == Some(id) {
                            found_after = true;
                        }
                    }
                }
                replica_has_more = page_has_more;
                if !page_has_more || !added_any {
                    break;
                }
                // Without an `after` cursor, 100 items per replica already covers the maximum
                // allowed `limit=100` across the merged result; with an `after` cursor, ensure we
                // have collected at least `effective_cap` items strictly after the cursor.
                if want_cursor.is_none() || (found_after && collected_after >= effective_cap) {
                    break;
                }
                let Some(next_cursor) = page_last_id.filter(|id| is_valid_video_id(id)) else {
                    break;
                };
                cursor = Some(next_cursor);
            }
            (target, ok, collected, replica_has_more)
        }
    });
    let results = futures_util::future::join_all(futs).await;

    let mut any_ok = false;
    let mut any_upstream_has_more = false;
    let mut by_id: HashMap<String, (u64, Value)> = HashMap::new();
    for (target, ok, items, replica_has_more) in results {
        if !ok {
            continue;
        }
        any_ok = true;
        if replica_has_more {
            any_upstream_has_more = true;
        }
        app.store.touch_group_activity(&target.group);
        for item in items {
            let Some(id) = item.get("id").and_then(Value::as_str) else {
                continue;
            };
            let status_s = item
                .get("status")
                .and_then(Value::as_str)
                .unwrap_or("completed");
            let created_at = item.get("created_at").and_then(Value::as_u64).unwrap_or(0);
            app.openai.video_jobs.record(
                id.to_owned(),
                target.group.clone(),
                target.url.clone(),
                is_non_terminal_video_status(status_s),
            );
            by_id
                .entry(id.to_owned())
                .or_insert_with(|| (created_at, item));
        }
    }

    if !any_ok {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_GATEWAY,
            "server_error",
            "upstream_unreachable",
            "Failed to query /v1/videos from any active video-capable endpoint",
        );
    }

    let mut rows: Vec<(String, u64, Value)> = by_id
        .into_iter()
        .map(|(id, (ts, val))| (id, ts, val))
        .collect();
    if order_asc {
        rows.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));
    } else {
        rows.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| b.0.cmp(&a.0)));
    }

    if let Some(after) = after_cursor {
        let Some(pos) = rows.iter().position(|(id, _, _)| id == after) else {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            return video_not_found(after, None);
        };
        rows.drain(..=pos);
    }

    let truncated = if rows.len() > effective_cap {
        rows.truncate(effective_cap);
        true
    } else {
        false
    };
    let has_more = truncated || any_upstream_has_more;

    let first_id = rows.first().map(|(id, _, _)| id.clone());
    let last_id = rows.last().map(|(id, _, _)| id.clone());
    let data: Vec<Value> = rows.into_iter().map(|(_, _, val)| val).collect();
    let body = json!({
        "object": "list",
        "data": data,
        "first_id": first_id,
        "last_id": last_id,
        "has_more": has_more,
    })
    .to_string();
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        body,
    )
        .into_response()
}

/// `GET /v1/videos/{id}` — route via sticky map with fallback probe across active video endpoints.
pub(super) async fn retrieve_video(
    State(app): State<Arc<App>>,
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

    if let Err(msg) = chaldea_prism::headers::single_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_content_type",
            msg,
        );
    }

    let id = match extract_valid_video_id(&app, path_res) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    match probe_video_json_by_id(&app, &Method::GET, &id, &headers).await {
        VideoProbeOutcome::Found {
            target,
            status,
            headers: resp_headers,
            bytes,
        } => {
            app.store.touch_group_activity(&target.group);
            record_video_json_response(&app, &target.group, &target.url, &bytes);
            build_buffered_response(status, resp_headers, &target.group, bytes)
        }
        VideoProbeOutcome::OtherStatus {
            target,
            status,
            headers: resp_headers,
            bytes,
        } => {
            if status.is_server_error() {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            }
            build_buffered_response(status, resp_headers, &target.group, bytes)
        }
        VideoProbeOutcome::UpstreamUnreachable => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_unreachable",
                format!("Failed to reach active video endpoint(s) while looking up '{id}'"),
            )
        }
        VideoProbeOutcome::NotFound { sticky } => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            video_not_found(&id, sticky.as_ref())
        }
    }
}

/// `GET /v1/videos/{id}/content` — zero-buffering streaming pass-through preserving HTTP `Range`.
pub(super) async fn stream_video_content(
    State(app): State<Arc<App>>,
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

    if let Err(msg) = chaldea_prism::headers::single_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_content_type",
            msg,
        );
    }

    let id = match extract_valid_video_id(&app, path_res) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    let (candidates, sticky) = ordered_candidates_for_id(&app, &id);
    if candidates.is_empty() {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return video_not_found(&id, sticky.as_ref());
    }

    // If unpinned (e.g. after Chaldea restart) and multiple video targets are live, locate the
    // owning endpoint via the shared metadata probe before opening the content stream.
    let target_list: Vec<RouteTarget> = if sticky.is_none() && candidates.len() > 1 {
        match probe_video_json_by_id(&app, &Method::GET, &id, &HeaderMap::new()).await {
            VideoProbeOutcome::Found { target, bytes, .. } => {
                record_video_json_response(&app, &target.group, &target.url, &bytes);
                vec![target]
            }
            VideoProbeOutcome::OtherStatus {
                target,
                status,
                headers: resp_headers,
                bytes,
            } => {
                if status.is_server_error() {
                    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                }
                return build_buffered_response(status, resp_headers, &target.group, bytes);
            }
            VideoProbeOutcome::UpstreamUnreachable => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return openai_error(
                    StatusCode::BAD_GATEWAY,
                    "server_error",
                    "upstream_unreachable",
                    format!("Failed to reach active video endpoint(s) while locating '{id}'"),
                );
            }
            VideoProbeOutcome::NotFound { sticky } => {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
                return video_not_found(&id, sticky.as_ref());
            }
        }
    } else {
        candidates
    };

    let content_path = format!("/v1/videos/{id}/content");
    let header_timeout = VIDEO_JSON_TIMEOUT.max(app.openai.effective_connect_timeout(&app));
    let mut active_guard: Option<InflightGuard> =
        Some(app.openai.acquire_inflight(&target_list[0].group));
    let mut last_err: Option<Response> = None;
    for (idx, target) in target_list.iter().enumerate() {
        let candidate_guard = if idx == 0 {
            active_guard
                .take()
                .unwrap_or_else(|| app.openai.acquire_inflight(&target.group))
        } else {
            let next_guard = app.openai.acquire_inflight(&target.group);
            drop(active_guard.take());
            next_guard
        };
        let send_res = tokio::time::timeout(
            header_timeout,
            send_upstream_http(
                &app,
                &target.url,
                &target.group,
                &Method::GET,
                &content_path,
                &headers,
                &[],
                false,
                candidate_guard,
            ),
        )
        .await;
        match send_res {
            Ok(Ok((upstream, inflight_guard))) => {
                if upstream.status == StatusCode::NOT_FOUND && target_list.len() > 1 {
                    active_guard = Some(inflight_guard);
                    continue;
                }
                if upstream.status.is_success() || upstream.status == StatusCode::NOT_MODIFIED {
                    app.store.touch_group_activity(&target.group);
                }
                return stream_upstream_response(
                    &app,
                    target.group.clone(),
                    upstream,
                    inflight_guard,
                );
            }
            Ok(Err(resp)) => {
                last_err = Some(*resp);
            }
            Err(_) => {
                last_err = Some(openai_error(
                    StatusCode::GATEWAY_TIMEOUT,
                    "server_error",
                    "upstream_timeout",
                    format!(
                        "Timed out waiting for response headers from {} for '/v1/videos/{id}/content'",
                        target.group
                    ),
                ));
            }
        }
    }

    app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
    last_err.unwrap_or_else(|| video_not_found(&id, sticky.as_ref()))
}

/// `DELETE /v1/videos/{id}` — route cancellation + disk cleanup to the owning rank-0 endpoint.
pub(super) async fn delete_video(
    State(app): State<Arc<App>>,
    path_res: Result<AxumPath<String>, PathRejection>,
    headers: HeaderMap,
) -> Response {
    app.openai.requests_total.fetch_add(1, Ordering::Relaxed);
    app.openai.touch_activity();

    if let Err(msg) = chaldea_prism::headers::single_content_type(&headers) {
        app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
        return openai_error(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "invalid_content_type",
            msg,
        );
    }

    let id = match extract_valid_video_id(&app, path_res) {
        Ok(id) => id,
        Err(resp) => return *resp,
    };

    match probe_video_json_by_id(&app, &Method::DELETE, &id, &headers).await {
        VideoProbeOutcome::Found {
            target,
            status,
            headers: resp_headers,
            bytes,
        } => {
            app.openai.video_jobs.remove(&id);
            app.store.touch_group_activity(&target.group);
            build_buffered_response(status, resp_headers, &target.group, bytes)
        }
        VideoProbeOutcome::OtherStatus {
            target,
            status,
            headers: resp_headers,
            bytes,
        } => {
            if status.is_server_error() {
                app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            }
            build_buffered_response(status, resp_headers, &target.group, bytes)
        }
        VideoProbeOutcome::UpstreamUnreachable => {
            // Preserve sticky entry on transient 502/504 so active-job idle protection stays
            // intact and a client retry routes cleanly to the owning rank-0.
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_unreachable",
                format!("Failed to reach active video endpoint(s) while deleting '{id}'"),
            )
        }
        VideoProbeOutcome::NotFound { sticky } => {
            app.openai.video_jobs.remove(&id);
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            video_not_found(&id, sticky.as_ref())
        }
    }
}

/// Complete a `POST /v1/videos` response by recording its sticky job ID when `2xx`.
pub(super) async fn finish_video_create_response(
    app: &App,
    target_group: &str,
    target_url: &str,
    upstream: UpstreamHttpResponse,
    inflight_guard: InflightGuard,
) -> Response {
    if !upstream.status.is_success() {
        return stream_upstream_response(app, target_group.to_owned(), upstream, inflight_guard);
    }
    let status = upstream.status;
    let headers = upstream.headers.clone();
    match tokio::time::timeout(
        VIDEO_JSON_TIMEOUT,
        read_upstream_body_bounded(upstream, MAX_VIDEO_JSON_BYTES),
    )
    .await
    {
        Ok(Ok(bytes)) => {
            record_video_json_response(app, target_group, target_url, &bytes);
            drop(inflight_guard);
            build_buffered_response(status, headers, target_group, bytes)
        }
        Ok(Err(msg)) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            openai_error(
                StatusCode::BAD_GATEWAY,
                "server_error",
                "upstream_read_failed",
                msg,
            )
        }
        Err(_) => {
            app.openai.errors_total.fetch_add(1, Ordering::Relaxed);
            openai_error(
                StatusCode::GATEWAY_TIMEOUT,
                "server_error",
                "upstream_timeout",
                "Timed out reading /v1/videos creation response",
            )
        }
    }
}
