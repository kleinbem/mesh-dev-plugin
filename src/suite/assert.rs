//! Response, JSON-path, log, and variable-substitution assertions for suite steps.

use std::collections::BTreeMap;

use anyhow::{Context, Result, anyhow};
use serde_json::Value;

use super::spec::{HttpResponse, RunCtx, StepSpec};

pub(super) fn check_log(step: &StepSpec, ctx: &RunCtx) -> Result<()> {
    if step.expect_log_contains.is_empty()
        && step.expect_log_not_contains.is_empty()
        && step.expect_log_count.is_empty()
    {
        return Ok(());
    }
    let log_path = &ctx.resolve_node(step.node.as_deref())?.log_path;
    let full = std::fs::read_to_string(log_path).unwrap_or_default();
    let start = match &step.log_since {
        Some(mark) => *ctx
            .log_marks
            .get(mark)
            .ok_or_else(|| anyhow!("log mark '{mark}' not set"))?,
        None => 0,
    };
    let log = full.get(start.min(full.len())..).unwrap_or_default();
    for needle in &step.expect_log_contains {
        anyhow::ensure!(
            log.contains(needle.as_str()),
            "mesh-llm log missing {needle:?}"
        );
    }
    for needle in &step.expect_log_not_contains {
        let hit = log.lines().find(|l| l.contains(needle.as_str()));
        anyhow::ensure!(
            hit.is_none(),
            "mesh-llm log unexpectedly contained {needle:?}: {}",
            hit.unwrap_or_default()
        );
    }
    for (needle, expected) in &step.expect_log_count {
        let got = log.lines().filter(|l| l.contains(needle.as_str())).count();
        anyhow::ensure!(
            got == *expected,
            "mesh-llm log has {got} lines containing {needle:?}, expected {expected}"
        );
    }
    Ok(())
}

pub(super) fn step_has_log_checks(step: &StepSpec) -> bool {
    !step.expect_log_contains.is_empty()
        || !step.expect_log_not_contains.is_empty()
        || !step.expect_log_count.is_empty()
        || step.log_mark.is_some()
}

pub(super) fn check_response(
    step: &StepSpec,
    resp: &HttpResponse,
    vars: &mut BTreeMap<String, String>,
) -> Result<()> {
    if step.dump {
        println!(
            "    [dump] HTTP {}: {}",
            resp.status,
            truncate(&resp.body, 20_000)
        );
    }
    if let Some(expected) = step.expect_status {
        anyhow::ensure!(
            resp.status == expected,
            "expected HTTP {expected}, got {}: {}",
            resp.status,
            truncate(&resp.body, 400)
        );
    } else if let Some([min, max]) = step.expect_status_range {
        anyhow::ensure!(
            resp.status >= min && resp.status <= max,
            "expected HTTP {min}..={max}, got {}: {}",
            resp.status,
            truncate(&resp.body, 400)
        );
    } else if step.expect_json.is_empty() && step.expect_contains.is_empty() {
        anyhow::ensure!(
            (200..300).contains(&resp.status),
            "expected 2xx HTTP status, got {}: {}",
            resp.status,
            truncate(&resp.body, 400)
        );
    }

    for needle in &step.expect_contains {
        let needle = substitute_str(needle, vars);
        anyhow::ensure!(
            resp.body.contains(&needle),
            "response body missing {needle:?}; body was: {}",
            truncate(&resp.body, 500)
        );
    }
    for forbidden in &step.expect_not_contains {
        let forbidden = substitute_str(forbidden, vars);
        anyhow::ensure!(
            !resp.body.contains(&forbidden),
            "response body unexpectedly contained {forbidden:?}; body was: {}",
            truncate(&resp.body, 500)
        );
    }
    for (name, expected) in &step.expect_headers {
        let lower = name.to_ascii_lowercase();
        let actual = resp.headers.get(&lower).ok_or_else(|| {
            anyhow!(
                "missing expected response header '{name}'; headers: {:?}",
                resp.headers
            )
        })?;
        let expected = substitute_str(expected, vars);
        anyhow::ensure!(
            actual.contains(&expected),
            "header '{name}' was {actual:?}, expected substring {expected:?}"
        );
    }
    for absent in &step.expect_absent_headers {
        let lower = absent.to_ascii_lowercase();
        anyhow::ensure!(
            !resp.headers.contains_key(&lower),
            "forbidden response header '{absent}' was unexpectedly present: {:?}",
            resp.headers.get(&lower)
        );
    }

    if !step.expect_json.is_empty() || !step.save_json.is_empty() {
        let parsed: Value = serde_json::from_str(&resp.body)
            .with_context(|| format!("response body is not JSON: {}", truncate(&resp.body, 400)))?;
        let root = normalize_tool_envelope(&parsed);

        for (path, expected_toml) in &step.expect_json {
            let expected = substitute_json(toml_to_json(expected_toml)?, vars);
            let actual = resolve_json_path(root, path);
            check_json_assertion(path, actual.as_ref(), &expected)?;
        }

        for (var_name, path) in &step.save_json {
            let val = resolve_json_path(root, path).ok_or_else(|| {
                anyhow!(
                    "save_json path '{path}' not found in {}",
                    truncate(&root.to_string(), 400)
                )
            })?;
            let as_str = match val {
                Value::String(s) => s,
                other => other.to_string(),
            };
            vars.insert(var_name.clone(), as_str);
        }
    }

    Ok(())
}

pub(super) fn normalize_tool_envelope(val: &Value) -> &Value {
    val.get("structuredContent").unwrap_or(val)
}

/// Resolve dotted JSON paths, supporting numeric array indices (`choices.0.message.content`)
/// AND automatic JSON-string parsing (`choices.0.message.content|json.plugin_instance_id`).
pub(super) fn resolve_json_path(root: &Value, path: &str) -> Option<Value> {
    let mut current = root.clone();
    for segment in path.split('.') {
        if let Some((key, transform)) = segment.split_once('|') {
            current = step_segment(&current, key)?;
            if transform == "json" {
                let s = current.as_str()?;
                current = serde_json::from_str(s).ok()?;
            }
        } else {
            current = step_segment(&current, segment)?;
        }
    }
    Some(current)
}

fn step_segment(val: &Value, seg: &str) -> Option<Value> {
    if let Ok(idx) = seg.parse::<usize>()
        && let Some(arr) = val.as_array()
    {
        return arr.get(idx).cloned();
    }
    val.get(seg).cloned()
}

pub(super) fn check_json_assertion(
    path: &str,
    actual: Option<&Value>,
    expected: &Value,
) -> Result<()> {
    if let Some(obj) = expected.as_object() {
        if let Some(exists) = obj.get("exists").and_then(Value::as_bool) {
            anyhow::ensure!(
                actual.is_some() == exists,
                "json path '{path}': expected exists={exists}, got {actual:?}"
            );
            return Ok(());
        }
        if let Some(min) = obj.get("gte").and_then(Value::as_f64) {
            let got = actual.and_then(Value::as_f64).ok_or_else(|| {
                anyhow!("json path '{path}': expected number >= {min}, got {actual:?}")
            })?;
            anyhow::ensure!(got >= min, "json path '{path}': {got} < {min}");
            return Ok(());
        }
        if let Some(min) = obj.get("len_gte").and_then(Value::as_u64) {
            let len = actual
                .and_then(Value::as_array)
                .map(|a| a.len() as u64)
                .ok_or_else(|| {
                    anyhow!("json path '{path}': expected array len >= {min}, got {actual:?}")
                })?;
            anyhow::ensure!(len >= min, "json path '{path}': len {len} < {min}");
            return Ok(());
        }
        if let Some(sub) = obj.get("contains").and_then(Value::as_str) {
            let s = actual.and_then(Value::as_str).ok_or_else(|| {
                anyhow!("json path '{path}': expected string containing {sub:?}, got {actual:?}")
            })?;
            anyhow::ensure!(
                s.contains(sub),
                "json path '{path}': {s:?} does not contain {sub:?}"
            );
            return Ok(());
        }
        if let Some(ne) = obj.get("ne") {
            anyhow::ensure!(
                actual != Some(ne),
                "json path '{path}': expected value != {ne}, got {actual:?}"
            );
            return Ok(());
        }
    }
    let actual =
        actual.ok_or_else(|| anyhow!("json path '{path}' missing (expected {expected})"))?;
    anyhow::ensure!(
        actual == expected,
        "json path '{path}': expected {expected}, got {actual}"
    );
    Ok(())
}

/// Resolve the suite root directory used for `${REPO_ROOT}` expansions:
/// 1. Explicit `REPO_ROOT` environment variable, when set and non-empty.
/// 2. Parent directory of the suite file's `suites/` folder (e.g. `$out/share/mesh-dev`
///    in Nix store installs or the git checkout root).
/// 3. `<prefix>/share/mesh-dev` next to the running `mesh-dev` binary, when present.
/// 4. Compile-time `CARGO_MANIFEST_DIR`.
pub(super) fn resolve_suite_repo_root(suite_path: Option<&std::path::Path>) -> String {
    let env_override = std::env::var("REPO_ROOT").ok();
    resolve_suite_repo_root_with(suite_path, env_override.as_deref())
}

pub(super) fn resolve_suite_repo_root_with(
    suite_path: Option<&std::path::Path>,
    env_override: Option<&str>,
) -> String {
    if let Some(explicit) = env_override.map(str::trim)
        && !explicit.is_empty()
    {
        return explicit.to_string();
    }
    if let Some(path) = suite_path {
        let abs = if path.is_absolute() {
            path.to_path_buf()
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(path))
                .unwrap_or_else(|_| path.to_path_buf())
        };
        if let Some(root) = abs.parent().and_then(std::path::Path::parent)
            && (root.join("fixtures").is_dir() || root.join("suites").is_dir())
        {
            return root.display().to_string();
        }
    }
    if let Ok(exe) = std::env::current_exe()
        && let Some(prefix) = exe.parent().and_then(std::path::Path::parent)
    {
        let share = prefix.join("share").join("mesh-dev");
        if share.is_dir() {
            return share.display().to_string();
        }
    }
    env!("CARGO_MANIFEST_DIR").to_string()
}

/// Expand `${VAR}` in TOML strings from the runner's environment.
pub(super) fn expand_env_toml(value: toml::Value, repo_root: &str) -> Result<toml::Value> {
    Ok(match value {
        toml::Value::String(s) => toml::Value::String(expand_env_str(&s, repo_root)?),
        toml::Value::Array(items) => toml::Value::Array(
            items
                .into_iter()
                .map(|item| expand_env_toml(item, repo_root))
                .collect::<Result<Vec<_>>>()?,
        ),
        toml::Value::Table(table) => toml::Value::Table(
            table
                .into_iter()
                .map(|(k, v)| Ok((k, expand_env_toml(v, repo_root)?)))
                .collect::<Result<toml::Table>>()?,
        ),
        other => other,
    })
}

fn expand_env_str(input: &str, repo_root: &str) -> Result<String> {
    let mut out = String::with_capacity(input.len());
    let mut rest = input;
    while let Some(start) = rest.find("${") {
        out.push_str(&rest[..start]);
        let after = &rest[start + 2..];
        let end = after
            .find('}')
            .ok_or_else(|| anyhow!("unterminated ${{ in {input:?}"))?;
        let name = &after[..end];
        let value = if name == "REPO_ROOT" {
            repo_root.to_string()
        } else {
            match std::env::var(name) {
                Ok(v) => v,
                Err(e) => {
                    return Err(e).with_context(|| {
                        format!("environment variable {name} (used in suite config) is unset")
                    });
                }
            }
        };
        out.push_str(&value);
        rest = &after[end + 1..];
    }
    out.push_str(rest);
    Ok(out)
}

pub(super) fn decode_chunked(raw: &str) -> String {
    let mut out = String::new();
    let mut rest = raw;
    loop {
        let Some((len_line, after_len)) = rest.split_once("\r\n") else {
            out.push_str(rest);
            break;
        };
        let hex_part = len_line.split(';').next().unwrap_or("").trim();
        let Ok(len) = usize::from_str_radix(hex_part, 16) else {
            out.push_str(rest);
            break;
        };
        if len == 0 {
            break;
        }
        if after_len.len() < len {
            out.push_str(after_len);
            break;
        }
        out.push_str(&after_len[..len]);
        rest = after_len[len..]
            .strip_prefix("\r\n")
            .unwrap_or(&after_len[len..]);
    }
    out
}

pub(super) fn toml_to_json(v: &toml::Value) -> Result<Value> {
    serde_json::to_value(v).context("convert TOML value to JSON")
}

pub(super) fn substitute_str(input: &str, vars: &BTreeMap<String, String>) -> String {
    let mut out = input.to_string();
    for (k, v) in vars {
        out = out.replace(&format!("${{{k}}}"), v);
    }
    out
}

pub(super) fn substitute_json(val: Value, vars: &BTreeMap<String, String>) -> Value {
    match val {
        // A string that is only `${VAR}` takes the variable's type, so `max_tokens = "${N}"` stays a number.
        Value::String(s) => {
            let out = substitute_str(&s, vars);
            let whole_var = s.starts_with("${") && s.ends_with('}') && s.matches("${").count() == 1;
            match out.parse::<i64>() {
                Ok(n) if whole_var && out != s => Value::from(n),
                _ => Value::String(out),
            }
        }
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|i| substitute_json(i, vars))
                .collect(),
        ),
        Value::Object(map) => Value::Object(
            map.into_iter()
                .map(|(k, v)| (k, substitute_json(v, vars)))
                .collect(),
        ),
        other => other,
    }
}

pub(super) fn truncate(s: &str, max: usize) -> String {
    if s.len() <= max {
        s.to_string()
    } else {
        format!("{}...", &s[..max])
    }
}
