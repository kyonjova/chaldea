use super::*;

// ---- Safe static Python recipe parser ----------------------------------------------------------

/// Strip Python `# ...` comments outside string literals, preserving full UTF-8 characters.
pub(super) fn strip_python_comments(src: &str) -> String {
    let mut out = String::with_capacity(src.len());
    let mut chars = src.char_indices().peekable();
    let mut in_quote: Option<char> = None;
    let mut triple = false;
    while let Some((idx, ch)) = chars.next() {
        if let Some(q) = in_quote {
            out.push(ch);
            if ch == '\\' && !triple {
                if let Some((_, esc)) = chars.next() {
                    out.push(esc);
                }
                continue;
            }
            if triple {
                if ch == q && src[idx..].starts_with(if q == '"' { "\"\"\"" } else { "'''" }) {
                    if let Some((_, c2)) = chars.next() {
                        out.push(c2);
                    }
                    if let Some((_, c3)) = chars.next() {
                        out.push(c3);
                    }
                    in_quote = None;
                    triple = false;
                }
            } else if ch == q {
                in_quote = None;
            }
            continue;
        }
        if ch == '#' {
            for (_, c) in chars.by_ref() {
                if c == '\n' {
                    out.push('\n');
                    break;
                }
            }
            continue;
        }
        if ch == '"' || ch == '\'' {
            let tri = if ch == '"' { "\"\"\"" } else { "'''" };
            if src[idx..].starts_with(tri) {
                in_quote = Some(ch);
                triple = true;
                out.push(ch);
                if let Some((_, c2)) = chars.next() {
                    out.push(c2);
                }
                if let Some((_, c3)) = chars.next() {
                    out.push(c3);
                }
                continue;
            }
            in_quote = Some(ch);
            triple = false;
        }
        out.push(ch);
    }
    out
}

pub(super) fn unquote_python_str(raw: &str) -> Option<String> {
    let t = raw.trim();
    let t = t
        .strip_prefix("f\"")
        .or_else(|| t.strip_prefix("r\""))
        .map(|s| format!("\"{s}"))
        .unwrap_or_else(|| t.to_owned());
    let s = t.as_str();
    if (s.starts_with('"') && s.ends_with('"') && s.len() >= 2)
        || (s.starts_with('\'') && s.ends_with('\'') && s.len() >= 2)
    {
        return Some(s[1..s.len() - 1].to_owned());
    }
    None
}

/// Evaluate simple positive Python integer expressions (`177_421_592_008`, `16 << 30`,
/// `1_000 + 16 * 357_052_416`, constant references).
pub fn eval_py_int(expr: &str, int_consts: &HashMap<String, u64>) -> Option<u64> {
    let cleaned = expr.trim();
    if cleaned.is_empty() {
        return None;
    }
    // Strip wrapping parens.
    if cleaned.starts_with('(') && cleaned.ends_with(')') {
        let mut depth = 0i32;
        let mut wraps_all = true;
        for (idx, ch) in cleaned.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 && idx + 1 < cleaned.len() {
                        wraps_all = false;
                        break;
                    }
                }
                _ => {}
            }
        }
        if wraps_all {
            return eval_py_int(&cleaned[1..cleaned.len() - 1], int_consts);
        }
    }
    // Python precedence: shift (`<<`) is lower than add/sub (`+`/`-`), which is lower than `*`/`//`.
    if let Some((pos, _)) = find_top_level_op(cleaned, &["<<"]) {
        let lhs = eval_py_int(&cleaned[..pos], int_consts)?;
        let rhs = eval_py_int(&cleaned[pos + 2..], int_consts)?;
        let shift = u32::try_from(rhs).ok()?;
        return lhs.checked_shl(shift);
    }
    if let Some((pos, op)) = find_top_level_op(cleaned, &["+", "-"]) {
        let lhs = eval_py_int(&cleaned[..pos], int_consts)?;
        let rhs = eval_py_int(&cleaned[pos + 1..], int_consts)?;
        return if op == "+" {
            lhs.checked_add(rhs)
        } else {
            lhs.checked_sub(rhs)
        };
    }
    // Multiply / floor-div: '*' / '//'
    if let Some((pos, op)) = find_top_level_op(cleaned, &["//", "*"]) {
        let lhs = eval_py_int(&cleaned[..pos], int_consts)?;
        let rhs = eval_py_int(&cleaned[pos + op.len()..], int_consts)?;
        return if op == "*" {
            lhs.checked_mul(rhs)
        } else {
            (rhs > 0).then(|| lhs / rhs)
        };
    }
    let no_us: String = cleaned.chars().filter(|&c| c != '_').collect();
    if let Ok(v) = no_us.parse::<u64>() {
        return Some(v);
    }
    if let Some(&v) = int_consts.get(cleaned) {
        return Some(v);
    }
    // Also handle `OBJ.attr` where `attr` is known (e.g. `QWEN4_35B_GEOMETRY.max_position_embeddings`).
    if let Some((_, attr)) = cleaned.rsplit_once('.')
        && let Some(&v) = int_consts.get(attr)
    {
        return Some(v);
    }
    None
}

pub(super) fn find_top_level_op<'a>(s: &str, ops: &[&'a str]) -> Option<(usize, &'a str)> {
    let bytes = s.as_bytes();
    let mut depth = 0i32;
    let mut found = None;
    let mut skip_until = 0usize;
    for (i, ch) in s.char_indices() {
        if i < skip_until {
            continue;
        }
        match ch {
            '(' | '[' | '{' => depth += 1,
            ')' | ']' | '}' => depth -= 1,
            _ if depth == 0 => {
                for &op in ops {
                    if s[i..].starts_with(op) && i > 0 {
                        // Avoid splitting `<-` and skip unary signs.
                        if op == "-" && bytes[i - 1] == b'<' {
                            continue;
                        }
                        found = Some((i, op));
                        skip_until = i + op.len();
                        break;
                    }
                }
            }
            _ => {}
        }
    }
    found
}

/// Extract balanced call argument body for every occurrence of `<ident>(` in `src`.
pub(super) fn find_calls<'a>(src: &'a str, ident: &str) -> Vec<&'a str> {
    let mut results = Vec::new();
    let bytes = src.as_bytes();
    let needle = format!("{ident}(");
    let mut pos = 0;
    while let Some(rel) = src[pos..].find(&needle) {
        let start = pos + rel;
        let prev_ok =
            start == 0 || !(bytes[start - 1].is_ascii_alphanumeric() || bytes[start - 1] == b'_');
        let open = start + ident.len();
        if prev_ok && let Some(close) = find_matching_paren(src, open) {
            results.push(&src[open + 1..close]);
            pos = close + 1;
            continue;
        }
        pos = start + needle.len();
    }
    results
}

pub(super) fn find_matching_paren(src: &str, open: usize) -> Option<usize> {
    let bytes = src.as_bytes();
    let open_ch = *bytes.get(open)?;
    let close_ch = match open_ch {
        b'(' => b')',
        b'[' => b']',
        b'{' => b'}',
        _ => return None,
    };
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut i = open;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        if b == b'"' || b == b'\'' {
            in_quote = Some(b);
        } else if b == open_ch {
            depth += 1;
        } else if b == close_ch {
            depth -= 1;
            if depth == 0 {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}

/// Split top-level `key=value` keyword arguments inside a Python call body.
pub(super) fn parse_kwargs(body: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    let bytes = body.as_bytes();
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut start = 0usize;
    let mut parts = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                parts.push(&body[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start < body.len() {
        parts.push(&body[start..]);
    }
    for part in parts {
        let trimmed = part.trim();
        if let Some((k, v)) = split_top_level_eq(trimmed) {
            let key = k.trim();
            if !key.is_empty() && key.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                map.insert(key.to_owned(), v.trim().to_owned());
            }
        }
    }
    map
}

pub(super) fn split_top_level_eq(s: &str) -> Option<(&str, &str)> {
    let bytes = s.as_bytes();
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut i = 0;
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b'=' if depth == 0 => {
                let next_eq = bytes.get(i + 1) == Some(&b'=');
                let prev_op = i > 0 && matches!(bytes[i - 1], b'!' | b'<' | b'>' | b'=');
                if !next_eq && !prev_op {
                    return Some((&s[..i], &s[i + 1..]));
                }
            }
            _ => {}
        }
        i += 1;
    }
    None
}

/// Extract supported TP sizes from `ranks=MappingProxyType({...})` or `ranks={1: ..., 2: ...}`
/// or comprehension `{world: ... for world in (2, 3, 4, 6)}`.
pub(super) fn parse_tp_sizes(expr: &str) -> Vec<u32> {
    let mut set = BTreeSet::new();
    let Some(brace) = expr.find('{') else {
        return Vec::new();
    };
    let Some(end) = find_matching_paren(expr, brace) else {
        return Vec::new();
    };
    let inner = &expr[brace + 1..end];

    // Pattern 1: comprehension `for <var> in (2, 3, 4, 6)` or `[2, 4]`
    if let Some(idx) = inner.find(" in ") {
        let rest = inner[idx + 4..].trim();
        if let Some(open) = rest.find(['(', '['])
            && let Some(close) = find_matching_paren(rest, open)
        {
            for tok in rest[open + 1..close].split(',') {
                if let Ok(n) = tok.trim().parse::<u32>()
                    && n > 0
                    && n <= 64
                {
                    set.insert(n);
                }
            }
            if !set.is_empty() {
                return set.into_iter().collect();
            }
        }
    }

    // Pattern 2: explicit dict keys `1: ..., 2: ..., 4: ...` at depth 0 inside `{ ... }`
    let bytes = inner.as_bytes();
    let mut depth = 0i32;
    let mut in_quote: Option<u8> = None;
    let mut start = 0usize;
    let mut i = 0;
    let mut entries = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if let Some(q) = in_quote {
            if b == b'\\' && i + 1 < bytes.len() {
                i += 2;
                continue;
            }
            if b == q {
                in_quote = None;
            }
            i += 1;
            continue;
        }
        match b {
            b'"' | b'\'' => in_quote = Some(b),
            b'(' | b'[' | b'{' => depth += 1,
            b')' | b']' | b'}' => depth -= 1,
            b',' if depth == 0 => {
                entries.push(&inner[start..i]);
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    if start < inner.len() {
        entries.push(&inner[start..]);
    }
    for entry in entries {
        if let Some((k, _)) = entry.split_once(':')
            && let Ok(n) = k.trim().parse::<u32>()
            && n > 0
            && n <= 64
        {
            set.insert(n);
        }
    }
    set.into_iter().collect()
}

pub(super) fn collect_module_constants(
    files: &BTreeMap<String, String>,
) -> (HashMap<String, String>, HashMap<String, u64>) {
    let mut str_consts: HashMap<String, String> = HashMap::new();
    let mut int_consts: HashMap<String, u64> = HashMap::new();
    for text in files.values() {
        let clean = strip_python_comments(text);
        for line in clean.lines() {
            let trimmed = line.trim();
            // Capture top-level `CONST = ...` and dict entries `"max_position_embeddings": 262144`
            if let Some((lhs, rhs)) = split_top_level_eq(trimmed) {
                let ident = lhs.trim().split(':').next().unwrap_or("").trim();
                if !ident.is_empty()
                    && ident
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b == b'_')
                {
                    if let Some(s) = unquote_python_str(rhs) {
                        str_consts.insert(ident.to_owned(), s);
                    } else if let Some(v) = eval_py_int(rhs, &int_consts) {
                        int_consts.insert(ident.to_owned(), v);
                    }
                }
            }
            if let Some(rest) = trimmed.strip_prefix("\"max_position_embeddings\"")
                && let Some((_, val)) = rest.split_once(':')
                && let Some(v) = eval_py_int(val.trim_end_matches(','), &int_consts)
            {
                int_consts.insert("max_position_embeddings".to_owned(), v);
            }
        }
    }
    (str_consts, int_consts)
}

pub(super) fn resolve_str(raw: &str, str_consts: &HashMap<String, String>) -> Option<String> {
    if let Some(s) = unquote_python_str(raw) {
        return Some(s);
    }
    let t = raw.trim();
    if let Some(v) = str_consts.get(t) {
        return Some(v.clone());
    }
    if let Some((_, attr)) = t.rsplit_once('.')
        && let Some(v) = str_consts.get(attr)
    {
        return Some(v.clone());
    }
    None
}

/// Statically parse all `Recipe(...)` and `Checkpoint(...)` declarations from one recipe folder's
/// `.py` files (filename -> text).
pub fn parse_recipe_folder(files: &BTreeMap<String, String>) -> Vec<RawRecipeEntry> {
    let Some(recipe_src) = files.get("recipe.py") else {
        return Vec::new();
    };
    let (str_consts, int_consts) = collect_module_constants(files);

    // Detect Engram / PLE usage across recipe files.
    let has_engram = files.values().any(|t| {
        let lower = t.to_ascii_lowercase();
        lower.contains("engram") || lower.contains("ple_embedding") || lower.contains("ple_prefix")
    });

    // Discover companion draft repos like `DFLY2_REPOSITORY` / `DFLY2_REVISION`.
    let mut draft_repos: Vec<(String, String, String)> = Vec::new();
    for (k, repo) in &str_consts {
        if let Some(prefix) = k.strip_suffix("_REPOSITORY") {
            let rev_key = format!("{prefix}_REVISION");
            if let Some(rev) = str_consts.get(&rev_key)
                && repo.contains('/')
            {
                draft_repos.push((prefix.to_ascii_lowercase(), repo.clone(), rev.clone()));
            }
        }
    }
    draft_repos.sort();

    // Detect diffusion / omni recipes from `hyperflare_diffusion_recipes` helpers & `page_tokens`.
    let uses_diffusion_params = files.values().any(|t| {
        t.contains("DiffusionResolutionsParameters") || t.contains("hyperflare_diffusion_recipes")
    });

    let clean_recipe = strip_python_comments(recipe_src);
    let mut out = Vec::new();
    for recipe_body in find_calls(&clean_recipe, "Recipe") {
        let rkw = parse_kwargs(recipe_body);
        let Some(recipe_name) = rkw.get("name").and_then(|v| resolve_str(v, &str_consts)) else {
            continue;
        };
        let default_served = rkw
            .get("served_model_name")
            .and_then(|v| resolve_str(v, &str_consts))
            .unwrap_or_else(|| recipe_name.clone());
        let context = rkw.get("context").and_then(|v| eval_py_int(v, &int_consts));
        let page_tokens = rkw
            .get("page_tokens")
            .and_then(|v| eval_py_int(v, &int_consts));
        let recipe_modality = if page_tokens == Some(0) {
            Some("diffusion".to_owned())
        } else if uses_diffusion_params {
            Some("omni".to_owned())
        } else {
            None
        };
        let recipe_tp = rkw
            .get("ranks")
            .map(|v| parse_tp_sizes(v))
            .unwrap_or_default();
        let Some(ckpts_expr) = rkw.get("checkpoints") else {
            continue;
        };

        for ckpt_body in find_calls(ckpts_expr, "Checkpoint") {
            let ckw = parse_kwargs(ckpt_body);
            let Some(alias) = ckw.get("alias").and_then(|v| resolve_str(v, &str_consts)) else {
                continue;
            };
            let Some(repository) = ckw
                .get("repository")
                .and_then(|v| resolve_str(v, &str_consts))
            else {
                continue;
            };
            let revision = ckw
                .get("revision")
                .and_then(|v| resolve_str(v, &str_consts))
                .unwrap_or_else(|| "main".to_owned());
            let served_model_name = ckw
                .get("served_model_name")
                .and_then(|v| resolve_str(v, &str_consts))
                .unwrap_or_else(|| default_served.clone());
            let architecture = ckw
                .get("architecture")
                .and_then(|v| resolve_str(v, &str_consts));
            let stored_bytes = ckw
                .get("stored_bytes")
                .and_then(|v| eval_py_int(v, &int_consts));
            let device_bytes = ckw
                .get("device_bytes")
                .and_then(|v| eval_py_int(v, &int_consts));
            let tp_sizes = ckw
                .get("ranks")
                .map(|v| parse_tp_sizes(v))
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| recipe_tp.clone());

            // Match `CONFIG_SHA256` when this checkpoint matches `MODEL_ID` (or is the sole checkpoint).
            let matches_schema_model = str_consts.get("MODEL_ID").is_none_or(|m| m == &repository);
            let config_sha256 = if matches_schema_model {
                str_consts.get("CONFIG_SHA256").cloned()
            } else {
                None
            };

            out.push(RawRecipeEntry {
                recipe: recipe_name.clone(),
                alias,
                served_model_name,
                repository,
                revision,
                architecture,
                context,
                stored_bytes,
                device_bytes,
                tp_sizes,
                has_engram,
                modality: recipe_modality.clone(),
                config_sha256,
                draft_repos: draft_repos.clone(),
            });
        }
    }
    out
}

// ---- Fetching from local checkout or GitHub ----------------------------------------------------

pub(super) fn find_recipes_roots(base: &Path) -> Vec<PathBuf> {
    [
        "hyperflare_recipes/recipes",
        "hyperflare_diffusion_recipes/recipes",
        "ignition/recipes",
        "recipes",
    ]
    .into_iter()
    .map(|rel| base.join(rel))
    .filter(|cand| cand.is_dir())
    .collect()
}

pub(super) fn load_source_local(base: &Path) -> Result<Vec<RawRecipeEntry>, String> {
    let roots = find_recipes_roots(base);
    if roots.is_empty() {
        return Err(format!(
            "no recipes directory found under {}",
            base.display()
        ));
    }
    let mut entries = Vec::new();
    let mut seen: HashSet<(String, String)> = HashSet::new();
    for root in roots {
        let mut dirs: Vec<PathBuf> = fs::read_dir(&root)
            .map_err(|e| format!("cannot read {}: {e}", root.display()))?
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        dirs.sort();
        for dir in dirs {
            let mut files = BTreeMap::new();
            if let Ok(read) = fs::read_dir(&dir) {
                for item in read.flatten() {
                    let p = item.path();
                    if p.extension().and_then(|e| e.to_str()) == Some("py")
                        && let Some(fname) = p.file_name().and_then(|s| s.to_str())
                        && let Ok(text) = fs::read_to_string(&p)
                    {
                        files.insert(fname.to_owned(), text);
                    }
                }
            }
            for entry in parse_recipe_folder(&files) {
                if seen.insert((entry.recipe.clone(), entry.alias.clone())) {
                    entries.push(entry);
                }
            }
        }
    }
    Ok(entries)
}

const MAX_CATALOG_FETCH_BYTES: usize = 8 * 1024 * 1024;

pub(super) fn optional_auth_token_for(url: &str) -> Option<String> {
    let token = if url.starts_with("https://huggingface.co/") {
        std::env::var("HF_TOKEN")
            .ok()
            .or_else(|| std::env::var("HUGGING_FACE_HUB_TOKEN").ok())
    } else if url.starts_with("https://api.github.com/")
        || url.starts_with("https://raw.githubusercontent.com/")
    {
        std::env::var("GITHUB_TOKEN")
            .ok()
            .or_else(|| std::env::var("GH_TOKEN").ok())
    } else {
        None
    };
    token
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.contains('\r') && !s.contains('\n'))
        .map(str::to_owned)
}

pub(super) async fn fetch_text(url: &str) -> Result<String, String> {
    let url = crate::http::ensure_http_url(url, "catalog URL")?;
    let mut req = crate::http::redirect_client()
        .get(url)
        .timeout(FETCH_TIMEOUT);
    if let Some(tok) = optional_auth_token_for(url)
        && let Ok(hv) = reqwest::header::HeaderValue::from_str(&format!("Bearer {tok}"))
    {
        req = req.header(reqwest::header::AUTHORIZATION, hv);
    }
    tokio::time::timeout(FETCH_TIMEOUT, async {
        let resp = req
            .send()
            .await
            .map_err(|e| crate::http::format_reqwest_error(url, e))?;
        let status = resp.status();
        if !status.is_success() {
            return Err(format!(
                "fetch failed (HTTP {}) for {}",
                status.as_u16(),
                crate::gateway::redact_secret_url(url)
            ));
        }
        crate::http::read_bounded_text(resp, url, MAX_CATALOG_FETCH_BYTES, true).await
    })
    .await
    .map_err(|_| {
        format!(
            "fetch timed out: {}",
            crate::gateway::redact_secret_url(url)
        )
    })?
}

pub(super) async fn load_source_github(
    repo: &str,
    branch: &str,
) -> Result<Vec<RawRecipeEntry>, String> {
    let tree_url = format!("https://api.github.com/repos/{repo}/git/trees/{branch}?recursive=1");
    let tree_text = fetch_text(&tree_url).await?;
    let tree: Value =
        serde_json::from_str(&tree_text).map_err(|e| format!("invalid GitHub tree JSON: {e}"))?;
    let items = tree["tree"]
        .as_array()
        .ok_or_else(|| "GitHub tree missing `tree` array".to_owned())?;

    // Group relevant `.py` files per recipe folder (`recipe.py`, `checkpoint_schema.py`,
    // `config.py`, `draft_config.py`, `geometry.py`).
    let mut by_folder: BTreeMap<String, Vec<(String, String)>> = BTreeMap::new();
    for item in items {
        if item["type"].as_str() != Some("blob") {
            continue;
        }
        let Some(path) = item["path"].as_str() else {
            continue;
        };
        let rel = path
            .strip_prefix("hyperflare_recipes/recipes/")
            .or_else(|| path.strip_prefix("hyperflare_diffusion_recipes/recipes/"))
            .or_else(|| path.strip_prefix("ignition/recipes/"));
        let Some(rel) = rel else { continue };
        let Some((folder, file)) = rel.split_once('/') else {
            continue;
        };
        if file.contains('/') {
            continue;
        }
        if matches!(
            file,
            "recipe.py" | "checkpoint_schema.py" | "config.py" | "draft_config.py" | "geometry.py"
        ) {
            by_folder
                .entry(folder.to_owned())
                .or_default()
                .push((file.to_owned(), path.to_owned()));
        }
    }

    let sem = Arc::new(Semaphore::new(8));
    let mut handles = Vec::new();
    for (folder, file_list) in by_folder {
        if !file_list.iter().any(|(f, _)| f == "recipe.py") {
            continue;
        }
        for (fname, full_path) in file_list {
            let sem = sem.clone();
            let folder = folder.clone();
            let raw_url = format!("https://raw.githubusercontent.com/{repo}/{branch}/{full_path}");
            handles.push(tokio::spawn(async move {
                let _permit = sem.acquire_owned().await.ok();
                let content = fetch_text(&raw_url).await.ok();
                (folder, fname, content)
            }));
        }
    }

    let mut fetched: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();
    for h in handles {
        if let Ok((folder, fname, Some(text))) = h.await {
            fetched.entry(folder).or_default().insert(fname, text);
        }
    }

    let mut entries = Vec::new();
    for files in fetched.values() {
        entries.extend(parse_recipe_folder(files));
    }
    Ok(entries)
}

pub(super) async fn fetch_source(src: &RecipeSourceConfig) -> Result<Vec<RawRecipeEntry>, String> {
    if let Some(local) = &src.local_path {
        let path = local.clone();
        return tokio::task::spawn_blocking(move || load_source_local(&path))
            .await
            .map_err(|e| format!("local recipe task failed: {e}"))?;
    }
    let repo = src.repo.as_deref().ok_or_else(|| {
        format!(
            "recipe source '{}' has neither repo nor local_path",
            src.name
        )
    })?;
    load_source_github(repo, &src.branch).await
}

/// Diff fork recipes against baseline sources so forks surface new recipes (`fork_new`) and
/// changed revisions/repos (`fork_override`) without duplicating unchanged baseline entries.
pub(super) fn diff_sources(
    sources: Vec<(String, Option<bool>, Vec<RawRecipeEntry>)>,
) -> Vec<DiffedEntry> {
    let mut out = Vec::new();
    let mut baseline: HashMap<(String, String), (String, String)> = HashMap::new();

    for (idx, (source_name, explicit_baseline, entries)) in sources.into_iter().enumerate() {
        let is_main = explicit_baseline
            .unwrap_or_else(|| idx == 0 || source_name.eq_ignore_ascii_case("main"));
        for entry in entries {
            let key = (entry.recipe.clone(), entry.alias.clone());
            if is_main {
                baseline.insert(key, (entry.repository.clone(), entry.revision.clone()));
                out.push(DiffedEntry {
                    entry,
                    source_name: source_name.clone(),
                    source_kind: "main",
                    overrides_repository: None,
                    overrides_revision: None,
                });
            } else if let Some((main_repo, main_rev)) = baseline.get(&key) {
                if main_repo == &entry.repository && main_rev == &entry.revision {
                    // Identical to main: omit duplicate.
                    continue;
                }
                out.push(DiffedEntry {
                    entry,
                    source_name: source_name.clone(),
                    source_kind: "fork_override",
                    overrides_repository: Some(main_repo.clone()),
                    overrides_revision: Some(main_rev.clone()),
                });
            } else {
                out.push(DiffedEntry {
                    entry,
                    source_name: source_name.clone(),
                    source_kind: "fork_new",
                    overrides_repository: None,
                    overrides_revision: None,
                });
            }
        }
    }
    out
}

/// Quote via `shell_join` because `target` is joined with configured `models_dir`/`cores_dir` and
/// may contain spaces or shell metacharacters.
pub(super) fn format_hf_command(repo: &str, rev: &str, target: &Path) -> String {
    crate::util::shell_join(&[
        "hf".to_owned(),
        "download".to_owned(),
        repo.to_owned(),
        "--revision".to_owned(),
        rev.to_owned(),
        "--local-dir".to_owned(),
        target.display().to_string(),
    ])
}

pub(super) fn build_draft_checkpoints(
    models_dir: &Path,
    draft_repos: &[(String, String, String)],
) -> Vec<DraftCheckpoint> {
    draft_repos
        .iter()
        .map(|(name, repo, rev)| {
            let ddir = models_dir.join(default_dir_name(repo));
            DraftCheckpoint {
                name: name.clone(),
                repository: repo.clone(),
                revision: rev.clone(),
                hf_command: format_hf_command(repo, rev, &ddir),
            }
        })
        .collect()
}

/// Evaluate local checkpoint readiness against an expected revision and optional `CONFIG_SHA256`.
/// Runs synchronous file hashing and must be invoked from a blocking thread.
pub(super) fn evaluate_local_checkpoint_status(
    local: &LocalModelDir,
    expected_rev: Option<&str>,
    config_sha256: Option<&str>,
) -> (&'static str, Option<String>, Option<bool>) {
    let sidecar_rev = local.revision.clone();
    let config_match = config_sha256.and_then(|expected| {
        let actual = file_sha256_hex(&local.path.join("config.json"))?;
        Some(actual.eq_ignore_ascii_case(expected))
    });
    let status = if expected_rev.is_some_and(|r| sidecar_rev.as_deref() == Some(r))
        || config_match == Some(true)
    {
        "up_to_date"
    } else if sidecar_rev.is_some() || config_match == Some(false) {
        "update_available"
    } else {
        "present_unverified"
    };
    (status, sidecar_rev, config_match)
}

pub(super) fn materialize_catalog(cfg: &CatalogConfig, fetched: &CachedFetch) -> CatalogResponse {
    let (disk_total_bytes, disk_free_bytes) = statvfs_bytes(&cfg.models_dir);
    let local_dirs = scan_local_dirs(&cfg.models_dir);
    let local_by_name: HashMap<&str, &LocalModelDir> = local_dirs
        .iter()
        .map(|d| (d.dir_name.as_str(), d))
        .collect();

    let mut recipes = Vec::with_capacity(fetched.diffed.len());
    for diff in &fetched.diffed {
        let e = &diff.entry;
        let local_only = e.repository.starts_with('/') || e.revision == "local";
        let dir_name = default_dir_name(&e.repository);
        let target_dir = if local_only && e.repository.starts_with('/') {
            PathBuf::from(&e.repository)
        } else {
            cfg.models_dir.join(&dir_name)
        };
        let hf_command = if local_only {
            String::new()
        } else {
            format_hf_command(&e.repository, &e.revision, &target_dir)
        };

        let draft_checkpoints = build_draft_checkpoints(&cfg.models_dir, &e.draft_repos);

        let (local_status, installed_revision, local_bytes) = if local_only {
            let exists = target_dir.is_dir();
            let safe_size = if exists {
                let in_managed_root = std::fs::canonicalize(&target_dir).ok().is_some_and(|ct| {
                    std::fs::canonicalize(&cfg.models_dir)
                        .ok()
                        .is_some_and(|mr| ct.starts_with(&mr))
                        || std::fs::canonicalize(cfg.effective_cores_dir())
                            .ok()
                            .is_some_and(|cr| ct.starts_with(&cr))
                });
                in_managed_root.then(|| scan_dir_stats(&target_dir, DirWalkCap::Exact).bytes)
            } else {
                None
            };
            (
                if exists { "up_to_date" } else { "local_only" },
                exists.then(|| "local".to_owned()),
                safe_size,
            )
        } else if let Some(local) = local_by_name.get(dir_name.as_str()) {
            let (status, sidecar_rev, _) = evaluate_local_checkpoint_status(
                local,
                Some(e.revision.as_str()),
                e.config_sha256.as_deref(),
            );
            (status, sidecar_rev, Some(local.bytes))
        } else {
            ("not_downloaded", None, None)
        };

        let export_command = format_diffusion_export_command(e);

        recipes.push(RecipeCatalogItem {
            recipe: e.recipe.clone(),
            alias: e.alias.clone(),
            served_model_name: e.served_model_name.clone(),
            repository: e.repository.clone(),
            revision: e.revision.clone(),
            architecture: e.architecture.clone(),
            context: e.context,
            stored_bytes: e.stored_bytes,
            device_bytes: e.device_bytes,
            tp_sizes: e.tp_sizes.clone(),
            has_engram: e.has_engram,
            modality: e.modality.clone(),
            export_command,
            source_kind: diff.source_kind,
            source_name: diff.source_name.clone(),
            overrides_repository: diff.overrides_repository.clone(),
            overrides_revision: diff.overrides_revision.clone(),
            local_only,
            dir_name,
            target_dir,
            hf_command,
            draft_checkpoints,
            local_status,
            installed_revision,
            local_bytes,
        });
    }

    CatalogResponse {
        models_dir: cfg.models_dir.clone(),
        disk_total_bytes,
        disk_free_bytes,
        is_network_fs: is_network_fs(&cfg.models_dir),
        fetched_at: fetched.fetched_at,
        sources: fetched.sources.clone(),
        recipes,
        local_dirs,
    }
}

/// Fetch (or reuse TTL-cached) parsed recipes without performing blocking local disk scans.
pub(super) async fn fetch_or_cached_recipes(app: &App, force_refresh: bool) -> CachedFetch {
    let ttl = Duration::from_secs(app.config.catalog.cache_ttl_seconds.max(60));
    if !force_refresh {
        let guard = app.catalog.cache.lock().await;
        if let Some(cached) = guard.as_ref()
            && cached.at.elapsed() < ttl
        {
            return cached.clone();
        }
    }

    let mut source_statuses = Vec::new();
    let mut raw_by_source = Vec::new();
    for src in &app.config.catalog.recipes {
        match fetch_source(src).await {
            Ok(list) => {
                source_statuses.push(SourceStatus {
                    name: src.name.clone(),
                    repo: src.repo.clone(),
                    branch: src.branch.clone(),
                    local_path: src.local_path.clone(),
                    ok: true,
                    recipe_count: list.len(),
                    error: None,
                });
                raw_by_source.push((src.name.clone(), src.baseline, list));
            }
            Err(err) => {
                source_statuses.push(SourceStatus {
                    name: src.name.clone(),
                    repo: src.repo.clone(),
                    branch: src.branch.clone(),
                    local_path: src.local_path.clone(),
                    ok: false,
                    recipe_count: 0,
                    error: Some(err),
                });
            }
        }
    }

    let any_ok = source_statuses.is_empty() || source_statuses.iter().any(|s| s.ok);
    let fetched = CachedFetch {
        at: Instant::now(),
        fetched_at: now_millis(),
        sources: source_statuses,
        diffed: diff_sources(raw_by_source),
    };
    if any_ok {
        *app.catalog.cache.lock().await = Some(fetched.clone());
    }
    fetched
}

/// Build a lowercased `repository -> modality` lookup from the TTL-cached recipe catalog,
/// warming or refreshing the recipe cache when needed so Cores never race Recipes.
pub(super) async fn recipe_modality_index(
    app: &App,
    force_refresh: bool,
) -> HashMap<String, String> {
    let fetched = fetch_or_cached_recipes(app, force_refresh).await;
    build_recipe_modality_index(&fetched.diffed)
}

pub(super) fn build_recipe_modality_index(diffed: &[DiffedEntry]) -> HashMap<String, String> {
    let mut index = HashMap::new();
    for d in diffed {
        if let Some(ref modality) = d.entry.modality {
            index
                .entry(d.entry.repository.to_ascii_lowercase())
                .or_insert_with(|| modality.clone());
        }
    }
    index
}

/// Fetch (or reuse cached) Ignition recipes across all configured sources and join with local
/// `/mnt/models` state.
pub async fn get_recipe_catalog(app: &App, force_refresh: bool) -> CatalogResponse {
    let fetched = fetch_or_cached_recipes(app, force_refresh).await;
    let cfg = app.config.catalog.clone();
    tokio::task::spawn_blocking(move || materialize_catalog(&cfg, &fetched))
        .await
        .unwrap_or_else(|_| materialize_catalog(&app.config.catalog, cached_empty()))
}

pub(super) fn cached_empty() -> &'static CachedFetch {
    static EMPTY: std::sync::OnceLock<CachedFetch> = std::sync::OnceLock::new();
    EMPTY.get_or_init(|| CachedFetch {
        at: Instant::now(),
        fetched_at: 0,
        sources: Vec::new(),
        diffed: Vec::new(),
    })
}
