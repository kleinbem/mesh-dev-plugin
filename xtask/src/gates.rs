//! Binary budget, per-module coverage gate, and mutation summary commands.

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use crate::{resolve_target_dir, run_in};

fn append_step_summary(markdown: &str) {
    if let Ok(path) = env::var("GITHUB_STEP_SUMMARY")
        && let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(path)
    {
        use std::io::Write;
        let _ = writeln!(f, "{markdown}");
    }
}

pub(crate) fn cmd_check_binary_budget(root: &Path) -> Result<(), String> {
    let target_dir = resolve_target_dir(root);
    let target_dir_str = target_dir.to_string_lossy().into_owned();
    run_in(
        root,
        "cargo",
        &[
            "build",
            "--locked",
            "--release",
            "--bin",
            "mesh-dev",
            "--target-dir",
            &target_dir_str,
        ],
    )?;
    let bin = target_dir.join(format!("release/mesh-dev{}", env::consts::EXE_SUFFIX));
    let bytes = fs::metadata(&bin)
        .map_err(|e| format!("stat {}: {e}", bin.display()))?
        .len();
    let kb = bytes / 1024;

    let mut samples = Vec::with_capacity(5);
    for _ in 0..5 {
        let t0 = std::time::Instant::now();
        let status = Command::new(&bin)
            .arg("--version")
            .stdout(Stdio::null())
            .status()
            .map_err(|e| format!("run --version: {e}"))?;
        if !status.success() {
            return Err(format!("mesh-dev --version exited with {status}"));
        }
        samples.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    samples.sort_by(|a, b| a.total_cmp(b));
    let start_ms = samples[samples.len() / 2];

    let probe_out = Command::new(&bin)
        .args(["mem-probe", "--gpu-probe", "off"])
        .output()
        .map_err(|e| format!("run mem-probe: {e}"))?;
    if !probe_out.status.success() {
        return Err("mesh-dev mem-probe failed".to_string());
    }
    let probe_text = String::from_utf8_lossy(&probe_out.stdout);
    let rss_opt = extract_json_u64(&probe_text, "self_rss_kb");
    let rss_display = match rss_opt {
        Some(kb) => format!("**{kb} KB**"),
        None => "unsupported".to_string(),
    };

    append_step_summary(&format!(
        "### Release Binary Size, Cold-Start & Idle RSS Budget\n\
         | Metric | Measured | Budget |\n\
         |---|---|---|\n\
         | `mesh-dev` (stripped) | **{kb} KB** | <= 7,000 KB |\n\
         | `--version` cold-start (median of 5) | **{start_ms:.1} ms** | <= 150 ms |\n\
         | Idle `self_rss_kb` (`mem-probe --gpu-probe off`) | {rss_display} | <= 6,144 KB |"
    ));
    println!(
        "mesh-dev release size: {kb} KB, cold-start: {start_ms:.1} ms, idle RSS: {rss_display}"
    );

    if kb > 7000 {
        return Err(format!("release binary {kb} KB exceeds 7,000 KB budget"));
    }
    if start_ms > 150.0 {
        return Err(format!(
            "cold-start median {start_ms:.1} ms exceeds 150 ms budget"
        ));
    }
    if let Some(rss_kb) = rss_opt
        && rss_kb > 6144
    {
        return Err(format!("idle RSS {rss_kb} KB exceeds 6,144 KB budget"));
    }
    Ok(())
}

fn extract_json_u64(text: &str, key: &str) -> Option<u64> {
    let needle = format!("\"{key}\":");
    let pos = text.find(&needle)?;
    let rest = text[pos + needle.len()..].trim_start();
    let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
    digits.parse::<u64>().ok()
}

pub(crate) fn evaluate_coverage_report(report: &str) -> Result<Vec<String>, String> {
    let gates: &[(&str, f64)] = &[
        ("src/env_probe.rs", 100.0),
        ("src/cli.rs", 85.0),
        ("src/faults.rs", 84.0),
        ("src/server/openai.rs", 80.0),
        ("src/models/", 75.0),
        ("src/server/mod.rs", 71.0),
        ("src/server/", 69.0),
        ("src/mesh_adapter", 65.0),
        ("src/inspector/", 66.0),
        ("src/mem_probe.rs", 65.0),
    ];
    let mut totals = vec![(0u64, 0u64); gates.len()];
    let mut core_total = (0u64, 0u64);

    for raw in report.lines() {
        let cols: Vec<&str> = raw.split_whitespace().collect();
        if cols.len() < 10 {
            continue;
        }
        let path = cols[0];
        let (Ok(lines_tot), Ok(lines_miss)) = (
            cols[cols.len() - 6].parse::<u64>(),
            cols[cols.len() - 5].parse::<u64>(),
        ) else {
            continue;
        };
        let covered = lines_tot.saturating_sub(lines_miss);
        let mut in_core = false;
        for (i, (prefix, _)) in gates.iter().enumerate() {
            if path.starts_with(prefix) {
                totals[i].0 += covered;
                totals[i].1 += lines_tot;
                in_core = true;
            }
        }
        if in_core {
            core_total.0 += covered;
            core_total.1 += lines_tot;
        }
    }

    let mut summary = Vec::new();
    let mut failures = Vec::new();
    for (i, (prefix, gate)) in gates.iter().enumerate() {
        let (cov, tot) = totals[i];
        if tot == 0 {
            failures.push(format!("{prefix}: no matching files"));
            continue;
        }
        let pct = 100.0 * cov as f64 / tot as f64;
        summary.push(format!("{prefix}: {pct:.2}% (gate >= {gate:.1}%)"));
        if pct < *gate {
            failures.push(format!("{prefix}: {pct:.2}% < {gate:.1}%"));
        }
    }
    let core_pct = if core_total.1 > 0 {
        100.0 * core_total.0 as f64 / core_total.1 as f64
    } else {
        0.0
    };
    summary.push(format!(
        "core_runtime_bundle: {core_pct:.2}% (gate >= 71.0%)"
    ));
    if core_pct < 71.0 {
        failures.push(format!("core_runtime_bundle: {core_pct:.2}% < 71.0%"));
    }
    if !failures.is_empty() {
        return Err(format!(
            "per-module coverage gate failed: {}",
            failures.join(", ")
        ));
    }
    Ok(summary)
}

pub(crate) fn cmd_check_coverage(root: &Path, path_arg: Option<&str>) -> Result<(), String> {
    let path = path_arg
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("cov.txt"));
    let text = fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    for line in evaluate_coverage_report(&text)? {
        println!("{line}");
    }
    Ok(())
}

pub(crate) fn summarize_mutants_outcomes(json_text: &str) -> Vec<(String, usize)> {
    let mut counts = std::collections::BTreeMap::<String, usize>::new();
    let mut pos = 0usize;
    let needle = "\"summary\":\"";
    let compact: String = json_text.chars().filter(|c| !c.is_whitespace()).collect();
    while let Some(found) = compact[pos..].find(needle) {
        let start = pos + found + needle.len();
        if let Some(end) = compact[start..].find('"') {
            let key = compact[start..start + end].to_string();
            *counts.entry(key).or_insert(0) += 1;
            pos = start + end + 1;
        } else {
            break;
        }
    }
    counts.into_iter().collect()
}

pub(crate) fn cmd_mutants_summary(root: &Path, path_arg: Option<&str>) -> Result<(), String> {
    let path = path_arg
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("mutants.out/outcomes.json"));
    if !path.exists() {
        return Ok(());
    }
    let text = fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    let mut lines = Vec::new();
    for (k, v) in summarize_mutants_outcomes(&text) {
        let line = format!("- **{k}**: {v}");
        println!("{line}");
        lines.push(line);
    }
    if !lines.is_empty() {
        append_step_summary(&lines.join("\n"));
    }
    Ok(())
}
