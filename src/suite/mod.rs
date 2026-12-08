//! Declarative TOML E2E test suite runner (`mesh-dev test-suite <suite.toml>...`).
//!
//! Launches an isolated `mesh-llm` instance (temporary `HOME`, non-conflicting ports),
//! executes declarative HTTP / OpenAI / plugin-op / Streamable-HTTP MCP / restart steps,
//! evaluates assertions, and prints a structured pass/fail (and `--repeat` flake) summary.

mod assert;
mod process;
mod runner;
mod spec;

use std::collections::BTreeMap;
use std::path::PathBuf;

use anyhow::{Context, Result, bail};

use runner::run_single_suite;
use spec::{StepFailureError, SuiteOutcome};

pub use spec::{
    HttpCallSpec, McpCallSpec, MeshSuiteConfig, ReadFileSpec, StepSpec, SuiteRunOptions, SuiteSpec,
};

fn format_flake_summary(
    repeat: u32,
    flakes: &BTreeMap<(String, String), Vec<String>>,
) -> Option<String> {
    if repeat <= 1 || flakes.is_empty() {
        return None;
    }
    let mut out = format!("=== Flake Summary ({repeat} runs) ===\n");
    for ((suite, step), lines) in flakes {
        out.push_str(&format!(
            "  {suite} :: {step} — failed {}/{repeat} runs\n",
            lines.len()
        ));
        for line in lines {
            out.push_str(&format!("    - {line}\n"));
        }
    }
    Some(out)
}

pub async fn run_suites(paths: &[PathBuf], opts: &SuiteRunOptions) -> Result<()> {
    let mut total_suites = 0usize;
    let mut total_steps = 0usize;
    let mut failures = Vec::new();
    let mut skipped = 0usize;
    let mut flakes: BTreeMap<(String, String), Vec<String>> = BTreeMap::new();
    let repeat = opts.repeat.max(1);

    for path in paths {
        total_suites += 1;
        let raw = std::fs::read_to_string(path)
            .with_context(|| format!("read suite file {}", path.display()))?;
        let spec: SuiteSpec =
            toml::from_str(&raw).with_context(|| format!("parse TOML suite {}", path.display()))?;
        println!("=== Suite: {} ({}) ===", spec.name, path.display());
        if !spec.description.is_empty() {
            println!("    {}", spec.description);
        }
        for run in 1..=repeat {
            let label = if repeat > 1 {
                format!("{} [run {run}/{repeat}]", spec.name)
            } else {
                spec.name.clone()
            };
            match run_single_suite(&spec, path, opts).await {
                Ok(SuiteOutcome::Passed(steps_ran)) => {
                    total_steps += steps_ran;
                    println!("PASS suite '{label}' ({steps_ran} steps)\n");
                }
                Ok(SuiteOutcome::Skipped(reason)) => {
                    println!("SKIP suite '{label}' ({reason})\n");
                    skipped += 1;
                    break;
                }
                Err(err) => {
                    eprintln!("FAIL suite '{label}': {err:#}\n");
                    if let Some(step_err) = err.downcast_ref::<StepFailureError>() {
                        flakes
                            .entry((spec.name.clone(), step_err.step_name.clone()))
                            .or_default()
                            .push(step_err.first_line.clone());
                    } else {
                        let msg = format!("{err:#}");
                        let first = msg.lines().next().unwrap_or(&msg).to_string();
                        flakes
                            .entry((spec.name.clone(), "<suite-setup>".to_string()))
                            .or_default()
                            .push(first);
                    }
                    failures.push(format!("{label}: {err:#}"));
                }
            }
        }
    }

    if let Some(summary) = format_flake_summary(repeat, &flakes) {
        eprint!("{summary}");
    }

    if !failures.is_empty() {
        bail!(
            "{} of {} suites failed:\n  - {}",
            failures.len(),
            total_suites,
            failures.join("\n  - ")
        );
    }
    println!(
        "ALL {} DECLARATIVE SUITES PASSED ({total_steps} total steps, {skipped} skipped)",
        total_suites - skipped
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use serde_json::json;

    use super::assert::{
        check_json_assertion, resolve_json_path, resolve_suite_repo_root_with, substitute_json,
    };
    use super::*;

    #[test]
    fn a_whole_variable_keeps_its_number_type() {
        let vars = BTreeMap::from([("N".to_string(), "1800".to_string())]);
        let body = json!({"max_tokens": "${N}", "content": "count to ${N}"});
        let out = substitute_json(body, &vars);
        assert_eq!(out["max_tokens"], json!(1800));
        assert_eq!(out["content"], json!("count to 1800"));
    }

    #[test]
    fn resolves_nested_json_string_paths_and_operators() {
        let payload = json!({
            "choices": [{
                "message": {
                    "content": r#"{"plugin_instance_id":"inst-42","count":5}"#
                }
            }]
        });
        let id = resolve_json_path(
            &payload,
            "choices.0.message.content|json.plugin_instance_id",
        );
        assert_eq!(id, Some(json!("inst-42")));
        let count = resolve_json_path(&payload, "choices.0.message.content|json.count");
        check_json_assertion("count", count.as_ref(), &json!({"gte": 3})).unwrap();
    }

    #[test]
    fn formats_repeat_flake_summary() {
        let mut flakes = BTreeMap::new();
        flakes.insert(
            ("06-handoff".to_string(), "native reloads".to_string()),
            vec![
                "expected HTTP 200, got 503".to_string(),
                "timed out waiting for response".to_string(),
            ],
        );
        assert!(format_flake_summary(1, &flakes).is_none());
        let summary = format_flake_summary(5, &flakes).expect("flake summary");
        assert!(summary.contains("06-handoff :: native reloads — failed 2/5 runs"));
        assert!(summary.contains("expected HTTP 200, got 503"));
        assert!(summary.contains("timed out waiting for response"));
    }

    #[test]
    fn parses_all_repo_suites() {
        let suites_dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("suites");
        let mut count = 0usize;
        for entry in std::fs::read_dir(&suites_dir).expect("read suites dir") {
            let path = entry.expect("dir entry").path();
            if path.extension().and_then(|e| e.to_str()) == Some("toml") {
                let raw = std::fs::read_to_string(&path).expect("read suite");
                let parsed: SuiteSpec =
                    toml::from_str(&raw).unwrap_or_else(|e| panic!("{}: {e}", path.display()));
                assert!(
                    !parsed.steps.is_empty(),
                    "suite {} has no steps",
                    path.display()
                );
                count += 1;
            }
        }
        assert!(count >= 5, "expected at least 5 suites, found {count}");
    }

    #[test]
    fn renders_extra_plugins_in_mesh_config() {
        let spec: SuiteSpec = toml::from_str(
            r#"
name = "extra-plugins-test"
[mesh]
exclusive_gpu = true
[[mesh.extra_plugins]]
name = "layerstream"
command = "/usr/local/bin/layerstream"
args = ["--model", "test.gguf"]
exclusive_gpu = true
[mesh.extra_plugins.env]
RUST_LOG = "info"
[[step]]
name = "noop"
sleep_ms = 1
"#,
        )
        .expect("parse suite");
        let rendered =
            process::render_mesh_config(&spec.mesh, Some("/tmp/mesh-dev"), "/repo").unwrap();
        assert!(rendered.contains("name = \"mesh-dev\""));
        assert!(rendered.contains("name = \"layerstream\""));
        assert!(rendered.contains("command = \"/usr/local/bin/layerstream\""));
        assert!(rendered.contains("RUST_LOG = \"info\""));

        let peer_cfg = MeshSuiteConfig {
            skip_mesh_dev: true,
            ..Default::default()
        };
        let peer_rendered = process::render_mesh_config(&peer_cfg, None, "/repo").unwrap();
        assert!(!peer_rendered.contains("mesh-dev"));
    }

    #[test]
    fn resolves_suite_repo_root_from_installed_share_layout() {
        let tmp = std::env::temp_dir().join(format!("mesh-dev-share-{}", std::process::id()));
        let suites_dir = tmp.join("share/mesh-dev/suites");
        let fixtures_dir = tmp.join("share/mesh-dev/fixtures/model-assets");
        std::fs::create_dir_all(&suites_dir).unwrap();
        std::fs::create_dir_all(&fixtures_dir).unwrap();
        let suite_file = suites_dir.join("10-model-assets.toml");
        std::fs::write(&suite_file, "name = \"10\"\n").unwrap();

        let resolved = resolve_suite_repo_root_with(Some(&suite_file), None);
        assert_eq!(resolved, tmp.join("share/mesh-dev").display().to_string());
        assert_eq!(
            resolve_suite_repo_root_with(Some(&suite_file), Some("   ")),
            tmp.join("share/mesh-dev").display().to_string()
        );
        assert_eq!(
            resolve_suite_repo_root_with(Some(&suite_file), Some("/explicit/root")),
            "/explicit/root"
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn parses_multinode_suite_and_step_node_target() {
        let raw = std::fs::read_to_string(
            Path::new(env!("CARGO_MANIFEST_DIR")).join("suites/13-multinode-private-mesh.toml"),
        )
        .expect("read multinode suite");
        let spec: SuiteSpec = toml::from_str(&raw).expect("parse multinode suite");
        assert_eq!(spec.mesh.nodes.len(), 2);
        assert_eq!(spec.mesh.nodes[0].name, "local");
        assert_eq!(spec.mesh.nodes[1].name, "peer");
        assert_eq!(spec.mesh.nodes[1].join_node.as_deref(), Some("local"));
        assert_eq!(spec.steps[1].node.as_deref(), Some("peer"));
    }

    #[test]
    fn native_runtime_cache_dir_prefers_explicit_then_user_default() {
        use super::process::native_runtime_cache_dir;
        let tmp = std::env::temp_dir().join(format!("mesh-dev-rt-{}", std::process::id()));
        let installed = tmp.join("skippy").join("native-runtimes");
        std::fs::create_dir_all(&installed).unwrap();
        let env = |pairs: &'static [(&'static str, &'static str)]| {
            move |key: &str| {
                pairs
                    .iter()
                    .find(|(k, _)| *k == key)
                    .map(|(_, v)| (*v).to_string())
            }
        };

        let explicit = native_runtime_cache_dir(
            env(&[("MESH_LLM_NATIVE_RUNTIME_CACHE_DIR", "/rt")]),
            Some(tmp.clone()),
        );
        assert_eq!(explicit.as_deref(), Some(Path::new("/rt")));
        // The user's own install is found when nothing is set.
        assert_eq!(
            native_runtime_cache_dir(env(&[]), Some(tmp.clone())),
            Some(installed.clone())
        );
        // An empty value counts as unset.
        assert_eq!(
            native_runtime_cache_dir(
                env(&[("MESH_LLM_NATIVE_RUNTIME_CACHE_DIR", "")]),
                Some(tmp.clone())
            ),
            Some(installed)
        );
        // SKIPPY_* is inherited unchanged, so nothing is added on top.
        assert_eq!(
            native_runtime_cache_dir(
                env(&[("SKIPPY_NATIVE_RUNTIME_CACHE_DIR", "/s")]),
                Some(tmp.clone())
            ),
            None
        );
        // No install at the default location: leave mesh-llm's own default alone.
        assert_eq!(
            native_runtime_cache_dir(env(&[]), Some(tmp.join("missing"))),
            None
        );
        std::fs::remove_dir_all(&tmp).unwrap();
    }
}
