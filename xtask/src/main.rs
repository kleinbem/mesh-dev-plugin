//! Pure-Rust workspace task runner (`cargo xtask <cmd>`).
//!
//! Uses only the Rust standard library so it compiles in < 1s with zero dependencies.

mod coverage_live;

use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::{Command, ExitCode, Stdio};

fn repo_root() -> PathBuf {
    let manifest_dir = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    manifest_dir
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or(manifest_dir)
}

fn run(cmd: &mut Command) -> Result<(), String> {
    let status = cmd
        .status()
        .map_err(|e| format!("failed to spawn {:?}: {e}", cmd.get_program()))?;
    if !status.success() {
        return Err(format!(
            "command {:?} exited with status {}",
            cmd.get_program(),
            status
        ));
    }
    Ok(())
}

fn run_in(root: &Path, program: &str, args: &[&str]) -> Result<(), String> {
    let mut cmd = Command::new(program);
    cmd.current_dir(root).args(args);
    run(&mut cmd)
}

fn extract_toml_version(text: &str) -> Option<String> {
    for line in text.lines() {
        let trimmed = line.trim_start();
        if let Some(rest) = trimmed.strip_prefix("version = \"")
            && let Some(end) = rest.find('"')
        {
            return Some(rest[..end].to_string());
        }
    }
    None
}

fn read_manifest_version(root: &Path, rel: &str) -> Result<String, String> {
    let text =
        fs::read_to_string(root.join(rel)).map_err(|e| format!("failed to read {rel}: {e}"))?;
    extract_toml_version(&text).ok_or_else(|| format!("version field not found in {rel}"))
}

fn cmd_check_versions(root: &Path) -> Result<(), String> {
    let cargo_ver = read_manifest_version(root, "Cargo.toml")?;
    let plugin_ver = read_manifest_version(root, "plugin.toml")?;
    println!("Cargo.toml={cargo_ver} plugin.toml={plugin_ver}");
    if cargo_ver != plugin_ver {
        return Err(format!(
            "version mismatch: Cargo.toml={cargo_ver} vs plugin.toml={plugin_ver}"
        ));
    }
    Ok(())
}

fn count_lines(bytes: &[u8]) -> usize {
    bytes.iter().filter(|&&b| b == b'\n').count()
        + usize::from(!bytes.is_empty() && !bytes.ends_with(b"\n"))
}

fn tracked_source_files(root: &Path) -> Result<Vec<String>, String> {
    if let Ok(out) = Command::new("git")
        .current_dir(root)
        .args(["ls-files", "*.rs", "*.sh"])
        .output()
        && out.status.success()
    {
        return Ok(String::from_utf8_lossy(&out.stdout)
            .lines()
            .filter(|l| !l.is_empty())
            .map(ToOwned::to_owned)
            .collect());
    }

    let out = Command::new("jj")
        .current_dir(root)
        .args(["--no-pager", "file", "list"])
        .output()
        .map_err(|e| format!("git ls-files failed and jj file list failed: {e}"))?;
    if !out.status.success() {
        return Err("both git ls-files and jj file list returned non-zero status".to_string());
    }
    Ok(String::from_utf8_lossy(&out.stdout)
        .lines()
        .filter(|l| l.ends_with(".rs") || l.ends_with(".sh"))
        .map(ToOwned::to_owned)
        .collect())
}

fn cmd_check_loc(root: &Path) -> Result<(), String> {
    let files = tracked_source_files(root)?;
    let mut bad = Vec::new();
    for rel in files {
        let path = root.join(&rel);
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        let lines = count_lines(&bytes);
        if lines > 2000 {
            bad.push((lines, rel));
        }
    }
    if !bad.is_empty() {
        eprintln!("ERROR: source files exceeding 2,000 LoC limit:");
        for (n, f) in &bad {
            eprintln!("  {n:5} {f}");
        }
        return Err(format!("{} file(s) exceed 2,000 LoC limit", bad.len()));
    }
    println!("All tracked source files are <= 2,000 LoC.");
    Ok(())
}

fn is_valid_semver(ver: &str) -> bool {
    let parts: Vec<&str> = ver.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.bytes().all(|b| b.is_ascii_digit())
                && (*p == "0" || !p.starts_with('0'))
                && p.parse::<u64>().is_ok()
        })
}

fn replace_line_prefix(text: &str, prefix: &str, suffix: &str, new_val: &str) -> Option<String> {
    let mut changed = false;
    let mut out = String::with_capacity(text.len() + 16);
    for segment in text.split_inclusive('\n') {
        let (line, nl) = segment
            .strip_suffix('\n')
            .map_or((segment, ""), |l| (l, "\n"));
        if let Some(rest) = line.strip_prefix(prefix)
            && let Some(end) = rest.find(suffix)
        {
            out.push_str(prefix);
            out.push_str(new_val);
            out.push_str(&rest[end..]);
            out.push_str(nl);
            changed = true;
            continue;
        }
        out.push_str(segment);
    }
    changed.then_some(out)
}

fn cmd_bump(root: &Path, ver: &str) -> Result<(), String> {
    if !is_valid_semver(ver) {
        return Err(format!("invalid semver: {ver}"));
    }
    for rel in ["Cargo.toml", "plugin.toml"] {
        let p = root.join(rel);
        let text = fs::read_to_string(&p).map_err(|e| format!("read {rel}: {e}"))?;
        let updated = replace_line_prefix(&text, "version = \"", "\"", ver)
            .ok_or_else(|| format!("version line not found in {rel}"))?;
        fs::write(&p, updated).map_err(|e| format!("write {rel}: {e}"))?;
    }
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .args(["metadata", "--format-version", "1", "--offline"])
        .stdout(Stdio::null());
    run(&mut cmd)?;
    cmd_check_versions(root)
}

fn resolve_backing_git_dir(root: &Path) -> Option<PathBuf> {
    if root.join(".git").exists() {
        return None;
    }
    let jj_repo_ptr = root.join(".jj/repo");
    if !jj_repo_ptr.is_file() {
        return None;
    }
    let rel = fs::read_to_string(&jj_repo_ptr).ok()?;
    let target_jj_repo = root.join(".jj").join(rel.trim());
    let backing_root = target_jj_repo.parent()?.parent()?;
    let git_dir = backing_root.join(".git");
    git_dir.is_dir().then_some(git_dir)
}

fn cmd_preflight(root: &Path) -> Result<(), String> {
    cmd_check_versions(root)?;
    cmd_check_loc(root)?;
    run_in(root, "cargo", &["fmt", "--all", "--", "--check"])?;
    run_in(root, "nix", &["fmt", "--", "--ci"])?;
    if Command::new("nix-check-workarounds")
        .arg("--help")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok_and(|s| s.success())
    {
        let mut cmd = Command::new("nix-check-workarounds");
        cmd.current_dir(root).arg(".");
        if let Some(git_dir) = resolve_backing_git_dir(root) {
            cmd.env("GIT_DIR", git_dir).env("GIT_WORK_TREE", root);
        }
        run(&mut cmd)?;
    } else {
        eprintln!("note: nix-check-workarounds not on PATH; skipping workaround-link check");
    }
    Ok(())
}

fn cmd_fmt(root: &Path) -> Result<(), String> {
    run_in(root, "cargo", &["fmt", "--all"])?;
    run_in(root, "nix", &["fmt"])
}

fn resolve_target_dir_with(
    root: &Path,
    cargo_target_dir: Option<&str>,
    home: Option<&str>,
) -> PathBuf {
    match cargo_target_dir {
        Some(val) if !val.trim().is_empty() => {
            let p = PathBuf::from(val);
            if p.is_relative() { root.join(p) } else { p }
        }
        _ => match home {
            Some(home) if !home.trim().is_empty() => root.join(home).join(".cache/mesh-dev-target"),
            _ => root.join("target"),
        },
    }
}

fn resolve_target_dir(root: &Path) -> PathBuf {
    let cargo_target_dir = env::var("CARGO_TARGET_DIR").ok();
    let home = env::var("HOME").ok();
    resolve_target_dir_with(root, cargo_target_dir.as_deref(), home.as_deref())
}

fn idle_cargo(root: &Path, args: &[&str]) -> Command {
    let target_dir = resolve_target_dir(root);
    #[cfg(target_os = "linux")]
    let mut cmd = {
        let mut c = Command::new("chrt");
        c.args(["--idle", "0", "ionice", "-c3", "cargo"]);
        c
    };
    #[cfg(not(target_os = "linux"))]
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .env("CARGO_TARGET_DIR", target_dir)
        .args(args);
    cmd
}

fn cmd_test_rust(root: &Path) -> Result<(), String> {
    let mut clippy = idle_cargo(
        root,
        &[
            "clippy",
            "--locked",
            "--workspace",
            "--all-targets",
            "-j",
            "4",
            "--",
            "-D",
            "warnings",
        ],
    );
    run(&mut clippy)?;
    let mut test = idle_cargo(
        root,
        &[
            "test",
            "--locked",
            "--workspace",
            "-j",
            "4",
            "--",
            "--test-threads",
            "1",
        ],
    );
    run(&mut test)
}

fn host_target() -> Result<String, String> {
    let out = Command::new("rustc")
        .arg("-vV")
        .output()
        .map_err(|e| format!("rustc -vV failed: {e}"))?;
    if !out.status.success() {
        return Err("rustc -vV returned non-zero status".to_string());
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    for line in stdout.lines() {
        if let Some(rest) = line.strip_prefix("host:") {
            return Ok(rest.trim().to_string());
        }
    }
    Err("host triple not found in rustc -vV".to_string())
}

fn cmd_archive(root: &Path, target_arg: Option<&str>) -> Result<(), String> {
    let host = host_target()?;
    let target = match target_arg {
        Some(t) if !t.is_empty() => {
            if t != host {
                return Err(format!(
                    "cross-target archive '{t}' is not supported on host '{host}'"
                ));
            }
            t.to_string()
        }
        _ => host,
    };
    let version = read_manifest_version(root, "plugin.toml")?;
    let target_dir = root.join("target");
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

    let dist = root.join("target/dist");
    if dist.exists() {
        fs::remove_dir_all(&dist).map_err(|e| format!("clean target/dist: {e}"))?;
    }
    let stage = dist.join("stage");
    let pkg_root = stage.join("mesh-dev");
    fs::create_dir_all(&pkg_root).map_err(|e| format!("create stage dir: {e}"))?;

    let bin_name = if target.contains("windows") {
        "mesh-dev.exe"
    } else {
        "mesh-dev"
    };
    let bin_src = target_dir.join("release").join(bin_name);
    let bin_dst = pkg_root.join(bin_name);
    fs::copy(&bin_src, &bin_dst).map_err(|e| format!("copy binary: {e}"))?;

    let manifest_out = Command::new(&bin_dst)
        .arg("manifest")
        .output()
        .map_err(|e| format!("run mesh-dev manifest: {e}"))?;
    if !manifest_out.status.success() {
        return Err("mesh-dev manifest failed".to_string());
    }
    fs::write(pkg_root.join("plugin-manifest.json"), &manifest_out.stdout)
        .map_err(|e| format!("write plugin-manifest.json: {e}"))?;

    for f in ["plugin.toml", "README.md", "LICENSE"] {
        fs::copy(root.join(f), pkg_root.join(f)).map_err(|e| format!("copy {f}: {e}"))?;
    }
    let web_ui_dst = pkg_root.join("web-ui");
    fs::create_dir_all(&web_ui_dst).map_err(|e| format!("create web-ui dir: {e}"))?;
    fs::copy(
        root.join("web-ui/register-mesh-plugin-ui.js"),
        web_ui_dst.join("register-mesh-plugin-ui.js"),
    )
    .map_err(|e| format!("copy web-ui bundle: {e}"))?;

    let stable_name = format!("mesh-dev-{target}.tar.gz");
    let versioned_name = format!("mesh-dev-{version}-{target}.tar.gz");
    let stable_path = dist.join(&stable_name);
    let versioned_path = dist.join(&versioned_name);

    run_in(
        &stage,
        "tar",
        &["czf", &stable_path.to_string_lossy(), "mesh-dev"],
    )?;
    fs::copy(&stable_path, &versioned_path).map_err(|e| format!("copy versioned archive: {e}"))?;

    for name in [&stable_name, &versioned_name] {
        let sum = Command::new("sha256sum")
            .current_dir(&dist)
            .arg(name)
            .output()
            .map_err(|e| format!("sha256sum {name}: {e}"))?;
        if !sum.status.success() {
            return Err(format!("sha256sum {name} failed"));
        }
        fs::write(dist.join(format!("{name}.sha256")), &sum.stdout)
            .map_err(|e| format!("write {name}.sha256: {e}"))?;
    }

    fs::remove_dir_all(&stage).map_err(|e| format!("cleanup stage: {e}"))?;
    println!(
        "Packaged {stable_name} and {versioned_name} in {}",
        dist.display()
    );
    Ok(())
}

fn cmd_e2e_suites(root: &Path, extra_args: &[String]) -> Result<(), String> {
    let mesh_llm = extra_args
        .first()
        .cloned()
        .or_else(|| env::var("MESH_LLM_BIN").ok())
        .unwrap_or_else(|| "mesh-llm".to_string());
    let mut suites = vec![
        "suites/01-core-inference-and-inspector.toml",
        "suites/02-plugin-contract-full.toml",
        "suites/03-request-transform.toml",
        "suites/04-startup-grace-and-backpressure.toml",
        "suites/05-security-boundaries.toml",
        "suites/06-exclusive-gpu-handoff.toml",
        "suites/07-exclusive-gpu-opt-out.toml",
        "suites/08-exclusive-gpu-edges.toml",
        "suites/09-exclusive-gpu-no-native.toml",
        "suites/10-model-assets.toml",
        "suites/12-alternation-and-faults.toml",
        "suites/13-multinode-private-mesh.toml",
        "suites/14-moa-sized-committee.toml",
        "suites/15-side-stream-default-tmpdir.toml",
        "suites/16-side-stream-long-tmpdir.toml",
        "suites/17-side-stream-empty-tmpdir.toml",
        "suites/18-plugin-transcription-catalog.toml",
    ];
    let mut cmd = Command::new("cargo");
    cmd.current_dir(root)
        .args(["run", "--locked", "--", "test-suite"])
        .args(suites.drain(..))
        .args(["--mesh-llm", &mesh_llm]);
    if extra_args.len() > 1 {
        cmd.args(&extra_args[1..]);
    }
    run(&mut cmd)
}

fn append_step_summary(markdown: &str) {
    if let Ok(path) = env::var("GITHUB_STEP_SUMMARY")
        && let Ok(mut f) = fs::OpenOptions::new().create(true).append(true).open(path)
    {
        use std::io::Write;
        let _ = writeln!(f, "{markdown}");
    }
}

fn cmd_check_binary_budget(root: &Path) -> Result<(), String> {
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

fn evaluate_coverage_report(report: &str) -> Result<Vec<String>, String> {
    let gates: &[(&str, f64)] = &[
        ("src/env_probe.rs", 100.0),
        ("src/cli.rs", 85.0),
        ("src/faults.rs", 84.0),
        ("src/server/openai.rs", 80.0),
        ("src/models/", 75.0),
        ("src/server/mod.rs", 71.0),
        ("src/server/", 69.0),
        ("src/mesh_adapter", 65.0),
        ("src/inspector.rs", 66.0),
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

fn cmd_check_coverage(root: &Path, path_arg: Option<&str>) -> Result<(), String> {
    let path = path_arg
        .map(PathBuf::from)
        .unwrap_or_else(|| root.join("cov.txt"));
    let text = fs::read_to_string(&path).map_err(|e| format!("read {}: {e}", path.display()))?;
    for line in evaluate_coverage_report(&text)? {
        println!("{line}");
    }
    Ok(())
}

fn summarize_mutants_outcomes(json_text: &str) -> Vec<(String, usize)> {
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

fn cmd_mutants_summary(root: &Path, path_arg: Option<&str>) -> Result<(), String> {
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

fn print_usage() {
    println!(
        "Usage: cargo xtask <command> [args]\n\
         \n\
         Commands:\n\
           check-versions      Verify Cargo.toml and plugin.toml versions match\n\
           check-loc           Verify no tracked source file exceeds 2,000 LoC\n\
           preflight           Run version, LoC, fmt, and workaround checks\n\
           fmt                 Format Rust and Nix files\n\
           test-rust           Run workspace clippy -D warnings + tests at idle priority\n\
           coverage            Measure LLVM line coverage with HTML report\n\
           coverage-live       Measure diff coverage of a mesh-llm ref (unit + live suites)\n\
           check-coverage      Verify per-module llvm-cov ratchets from summary output\n\
           check-binary-budget Build release binary and enforce size, cold-start, and RSS budgets\n\
           mutants-summary     Summarize cargo-mutants outcomes.json\n\
           e2e-suites          Run all declarative TOML E2E suites against mesh-llm\n\
           archive [target]    Build release binary and package mesh-dev archive\n\
           bump <version>      Bump semver across Cargo.toml, plugin.toml, and Cargo.lock"
    );
}

fn main() -> ExitCode {
    let args: Vec<String> = env::args().skip(1).collect();
    let root = repo_root();
    let res = match args.first().map(String::as_str) {
        None | Some("-h" | "--help" | "help") => {
            print_usage();
            Ok(())
        }
        Some("check-versions") => cmd_check_versions(&root),
        Some("check-loc") => cmd_check_loc(&root),
        Some("preflight") => cmd_preflight(&root),
        Some("fmt") => cmd_fmt(&root),
        Some("test-rust") => cmd_test_rust(&root),
        Some("coverage") => run_in(
            &root,
            "cargo",
            &[
                "llvm-cov",
                "--locked",
                "-p",
                "mesh-dev",
                "--html",
                "--",
                "--test-threads",
                "1",
            ],
        ),
        Some("coverage-live") => coverage_live::cmd_coverage_live(&root, &args[1..]),
        Some("check-coverage") => cmd_check_coverage(&root, args.get(1).map(String::as_str)),
        Some("check-binary-budget") => cmd_check_binary_budget(&root),
        Some("mutants-summary") => cmd_mutants_summary(&root, args.get(1).map(String::as_str)),
        Some("e2e-suites") => cmd_e2e_suites(&root, &args[1..]),
        Some("archive") => cmd_archive(&root, args.get(1).map(String::as_str)),
        Some("bump") => match args.get(1) {
            Some(ver) => cmd_bump(&root, ver),
            None => Err("usage: cargo xtask bump <major.minor.patch>".to_string()),
        },
        Some(other) => Err(format!("unknown xtask command '{other}' (run --help)")),
    };

    match res {
        Ok(()) => ExitCode::SUCCESS,
        Err(msg) => {
            eprintln!("error: {msg}");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validates_semver_strings() {
        assert!(is_valid_semver("0.2.0"));
        assert!(is_valid_semver("1.10.2"));
        assert!(!is_valid_semver("0.2"));
        assert!(!is_valid_semver("v0.2.0"));
        assert!(!is_valid_semver("01.2.3"));
        assert!(!is_valid_semver("1.02.3"));
    }

    #[test]
    fn counts_unterminated_final_line() {
        assert_eq!(count_lines(b""), 0);
        assert_eq!(count_lines(b"a\nb\n"), 2);
        assert_eq!(count_lines(b"a\nb"), 2);
    }

    #[test]
    fn extracts_and_replaces_versions() {
        let toml = "[workspace.package]\nversion = \"0.2.0\"\nedition = \"2024\"\n";
        assert_eq!(extract_toml_version(toml).as_deref(), Some("0.2.0"));
        let bumped = replace_line_prefix(toml, "version = \"", "\"", "0.3.0");
        assert_eq!(
            bumped.as_deref(),
            Some("[workspace.package]\nversion = \"0.3.0\"\nedition = \"2024\"\n")
        );
    }

    #[test]
    fn check_versions_and_loc_succeed_on_repo() {
        let root = repo_root();
        assert!(cmd_check_versions(&root).is_ok());
        assert!(cmd_check_loc(&root).is_ok());
    }

    #[test]
    fn resolves_relative_and_absolute_target_dirs() {
        let root = Path::new("/workspace/mesh-dev-plugin");
        assert_eq!(
            resolve_target_dir_with(root, None, Some("/home/martin")),
            PathBuf::from("/home/martin/.cache/mesh-dev-target")
        );
        assert_eq!(
            resolve_target_dir_with(root, None, Some(".")),
            PathBuf::from("/workspace/mesh-dev-plugin/./.cache/mesh-dev-target")
        );
        assert_eq!(
            resolve_target_dir_with(root, Some("custom-target"), Some("/home/martin")),
            PathBuf::from("/workspace/mesh-dev-plugin/custom-target")
        );
    }

    #[test]
    fn evaluates_coverage_gates_and_mutants_summary() {
        let sample_cov = "\
src/env_probe.rs       61 0 100.00% 5 0 100.00% 66 0 100.00% 0 0 -
src/cli.rs             35 4  88.57% 6 2  66.67% 38 5  86.84% 0 0 -
src/faults.rs         235 33 85.96% 42 7 83.33% 231 33 85.71% 0 0 -
src/server/openai.rs  241 43 82.16% 18 4 77.78% 219 42 80.82% 0 0 -
src/models/mod.rs     168 40 76.19% 18 8 55.56% 191 43 77.49% 0 0 -
src/server/mod.rs     195 59 69.74% 36 11 69.44% 208 58 72.12% 0 0 -
src/mesh_adapter/m.rs 637 144 77.39% 48 19 60.42% 655 106 83.82% 0 0 -
src/inspector.rs      687 195 71.62% 45 13 71.11% 771 257 66.67% 0 0 -
src/mem_probe.rs      299 100 66.55% 33 8 75.76% 288 80 72.22% 0 0 -
";
        let summary = evaluate_coverage_report(sample_cov).expect("gates should pass");
        assert!(
            summary
                .iter()
                .any(|s| s.starts_with("core_runtime_bundle:"))
        );

        let mutants_json = r#"{"outcomes":[{"summary":"CaughtMutant"},{"summary":"CaughtMutant"},{"summary":"MissedMutant"}]}"#;
        let counts = summarize_mutants_outcomes(mutants_json);
        assert_eq!(
            counts,
            vec![
                ("CaughtMutant".to_string(), 2),
                ("MissedMutant".to_string(), 1)
            ]
        );
    }
}
