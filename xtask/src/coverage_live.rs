//! Live diff-coverage runner (`cargo xtask coverage-live --mesh-llm-ref <sha>`).
//!
//! Ported from `~/.cache/mesh-3195-e2e/gh-coverage.sh`:
//! measures line coverage of a `mesh-llm` change (relative to its merge base
//! with `Mesh-LLM/mesh-llm` `main`) across both unit tests and live `mesh-dev`
//! declarative E2E suites.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::path::{Path, PathBuf};
use std::process::Command;

use crate::run;

const DEFAULT_MESH_REPO: &str = "https://github.com/kleinbem/mesh-llm.git";
const UPSTREAM_MESH_REPO: &str = "https://github.com/Mesh-LLM/mesh-llm.git";
const DEFAULT_GGUF_URL: &str =
    "https://huggingface.co/unsloth/Qwen3-0.6B-GGUF/resolve/main/Qwen3-0.6B-Q4_K_M.gguf";
const DEFAULT_SUITES: &[&str] = &[
    "suites/07-exclusive-gpu-opt-out.toml",
    "suites/06-exclusive-gpu-handoff.toml",
    "suites/08-exclusive-gpu-edges.toml",
    "suites/09-exclusive-gpu-no-native.toml",
];

struct LiveCovArgs {
    mesh_llm_ref: String,
    mesh_llm_repo: String,
    mesh_llm_dir: Option<PathBuf>,
    suites: Vec<String>,
}

fn parse_args(args: &[String]) -> Result<LiveCovArgs, String> {
    let mut mesh_llm_ref: Option<String> = None;
    let mut mesh_llm_repo = DEFAULT_MESH_REPO.to_string();
    let mut mesh_llm_dir: Option<PathBuf> = None;
    let mut suites: Vec<String> = Vec::new();

    let mut i = 0;
    while i < args.len() {
        match args[i].as_str() {
            "--mesh-llm-ref" => {
                i += 1;
                mesh_llm_ref = Some(
                    args.get(i)
                        .ok_or("--mesh-llm-ref requires a value")?
                        .clone(),
                );
            }
            "--mesh-llm-repo" => {
                i += 1;
                let v = args.get(i).ok_or("--mesh-llm-repo requires a value")?;
                mesh_llm_repo = if v.contains("://") {
                    v.clone()
                } else {
                    format!("https://github.com/{v}.git")
                };
            }
            "--mesh-llm-dir" => {
                i += 1;
                mesh_llm_dir = Some(PathBuf::from(
                    args.get(i).ok_or("--mesh-llm-dir requires a value")?,
                ));
            }
            "--suite" => {
                i += 1;
                suites.push(args.get(i).ok_or("--suite requires a path")?.clone());
            }
            other => return Err(format!("unknown coverage-live argument '{other}'")),
        }
        i += 1;
    }

    let mesh_llm_ref = mesh_llm_ref.ok_or(
        "usage: cargo xtask coverage-live --mesh-llm-ref <sha|branch> [--mesh-llm-repo <owner/repo>] [--mesh-llm-dir <path>] [--suite <path>...]",
    )?;
    if suites.is_empty() {
        suites = DEFAULT_SUITES.iter().map(|s| (*s).to_string()).collect();
    }
    Ok(LiveCovArgs {
        mesh_llm_ref,
        mesh_llm_repo,
        mesh_llm_dir,
        suites,
    })
}

fn git_output(dir: &Path, args: &[&str]) -> Result<String, String> {
    let out = Command::new("git")
        .current_dir(dir)
        .args(args)
        .output()
        .map_err(|e| format!("git {:?} failed: {e}", args))?;
    if !out.status.success() {
        return Err(format!(
            "git {:?} failed: {}",
            args,
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    Ok(String::from_utf8_lossy(&out.stdout).to_string())
}

fn parse_llvm_cov_env(mesh_dir: &Path) -> Result<Vec<(String, String)>, String> {
    let out = Command::new("cargo")
        .current_dir(mesh_dir)
        .args(["llvm-cov", "show-env", "--export-prefix"])
        .output()
        .map_err(|e| format!("cargo llvm-cov show-env failed: {e}"))?;
    if !out.status.success() {
        return Err(format!(
            "cargo llvm-cov show-env failed: {}",
            String::from_utf8_lossy(&out.stderr)
        ));
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut vars = Vec::new();
    for line in stdout.lines() {
        let trimmed = line.trim().strip_prefix("export ").unwrap_or(line.trim());
        if let Some((k, raw_v)) = trimmed.split_once('=') {
            let v = raw_v
                .trim()
                .trim_start_matches('\'')
                .trim_end_matches('\'')
                .trim_start_matches('"')
                .trim_end_matches('"');
            vars.push((k.trim().to_string(), v.to_string()));
        }
    }
    Ok(vars)
}

pub fn parse_diff_added_lines(diff: &str) -> BTreeMap<String, BTreeSet<usize>> {
    let mut changed: BTreeMap<String, BTreeSet<usize>> = BTreeMap::new();
    let mut cur: Option<String> = None;
    for line in diff.lines() {
        if let Some(rest) = line.strip_prefix("+++ ") {
            let p = rest.trim();
            cur = (p != "/dev/null").then(|| p.strip_prefix("b/").unwrap_or(p).to_string());
        } else if line.starts_with("@@")
            && let Some(ref file) = cur
            && let Some(plus) = line.split('+').nth(1)
            && let Some(hunk) = plus.split(' ').next()
        {
            let mut parts = hunk.split(',');
            if let Ok(start) = parts.next().unwrap_or("0").parse::<usize>() {
                let count = parts
                    .next()
                    .and_then(|s| s.parse::<usize>().ok())
                    .unwrap_or(1);
                let set = changed.entry(file.clone()).or_default();
                for n in start..start + count {
                    set.insert(n);
                }
            }
        }
    }
    changed
}

fn is_test_path(path: &str) -> bool {
    let base = Path::new(path)
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("");
    path.contains("_tests/")
        || path.contains("/tests/")
        || base == "tests.rs"
        || base == "test_support.rs"
        || base.ends_with("_tests.rs")
}

#[derive(Default)]
struct RustLexState {
    block_comment_depth: usize,
    in_string: bool,
    string_escaped: bool,
    raw_hashes: Option<usize>,
}

impl RustLexState {
    fn is_top_level(&self) -> bool {
        self.block_comment_depth == 0 && !self.in_string && self.raw_hashes.is_none()
    }

    fn scan_line(&mut self, line: &str, mut on_code_byte: impl FnMut(u8)) {
        let bytes = line.as_bytes();
        let mut k = 0usize;
        while k < bytes.len() {
            if self.block_comment_depth > 0 {
                if bytes[k] == b'/' && bytes.get(k + 1) == Some(&b'*') {
                    self.block_comment_depth += 1;
                    k += 2;
                    continue;
                }
                if bytes[k] == b'*' && bytes.get(k + 1) == Some(&b'/') {
                    self.block_comment_depth -= 1;
                    k += 2;
                    continue;
                }
                k += 1;
                continue;
            }
            if let Some(hashes) = self.raw_hashes {
                if bytes[k] == b'"'
                    && bytes.len() >= k + 1 + hashes
                    && bytes[k + 1..k + 1 + hashes].iter().all(|&b| b == b'#')
                {
                    self.raw_hashes = None;
                    k += 1 + hashes;
                    continue;
                }
                k += 1;
                continue;
            }
            if self.in_string {
                if self.string_escaped {
                    self.string_escaped = false;
                } else if bytes[k] == b'\\' {
                    self.string_escaped = true;
                } else if bytes[k] == b'"' {
                    self.in_string = false;
                }
                k += 1;
                continue;
            }
            if bytes[k] == b'/' && bytes.get(k + 1) == Some(&b'/') {
                break;
            }
            if bytes[k] == b'/' && bytes.get(k + 1) == Some(&b'*') {
                self.block_comment_depth += 1;
                k += 2;
                continue;
            }
            if bytes[k] == b'r' || (bytes[k] == b'b' && bytes.get(k + 1) == Some(&b'r')) {
                let start = if bytes[k] == b'b' { k + 2 } else { k + 1 };
                let mut h = 0usize;
                while bytes.get(start + h) == Some(&b'#') {
                    h += 1;
                }
                if bytes.get(start + h) == Some(&b'"') {
                    self.raw_hashes = Some(h);
                    k = start + h + 1;
                    continue;
                }
            }
            if bytes[k] == b'b'
                && bytes.get(k + 1) == Some(&b'\'')
                && let Some(len) = char_literal_len(&line[k + 1..])
            {
                k += 1 + len;
                continue;
            }
            if bytes[k] == b'"' {
                self.in_string = true;
                self.string_escaped = false;
                k += 1;
                continue;
            }
            if bytes[k] == b'\''
                && let Some(len) = char_literal_len(&line[k..])
            {
                k += len;
                continue;
            }
            if bytes[k] == b'\''
                && bytes
                    .get(k + 1)
                    .is_some_and(|b| b.is_ascii_alphabetic() || *b == b'_')
            {
                // Lifetime token: consume `'ident` so `'r"..."` never looks like a raw-string prefix.
                k += 1;
                while bytes
                    .get(k)
                    .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
                {
                    k += 1;
                }
                continue;
            }
            on_code_byte(bytes[k]);
            k += 1;
        }
        // `src.lines()` strips the newline; a trailing `\` inside a string escaped that newline.
        if self.in_string && self.string_escaped {
            self.string_escaped = false;
        }
    }
}

/// Return the byte length of a complete Rust character literal starting at `s` (e.g. `'é'`,
/// `'\"'`, `'\x22'`, `'\u{1F600}'`), or `None` for lifetimes such as `'a` and `'static`.
fn char_literal_len(s: &str) -> Option<usize> {
    let rest = s.strip_prefix('\'')?;
    let mut chars = rest.char_indices();
    let (_, first) = chars.next()?;
    if first == '\'' {
        return None;
    }
    if first != '\\' {
        let (close_idx, close) = chars.next()?;
        return (close == '\'').then_some(1 + close_idx + 1);
    }
    let (_, esc) = chars.next()?;
    match esc {
        'x' => {
            let (_, h1) = chars.next()?;
            let (_, h2) = chars.next()?;
            if !h1.is_ascii_hexdigit() || !h2.is_ascii_hexdigit() {
                return None;
            }
            let (close_idx, close) = chars.next()?;
            (close == '\'').then_some(1 + close_idx + 1)
        }
        'u' => {
            let (_, open) = chars.next()?;
            if open != '{' {
                return None;
            }
            let mut saw_hex = false;
            for (_, ch) in chars.by_ref() {
                if ch == '}' {
                    if !saw_hex {
                        return None;
                    }
                    let (close_idx, close) = chars.next()?;
                    return (close == '\'').then_some(1 + close_idx + 1);
                }
                if ch != '_' && !ch.is_ascii_hexdigit() {
                    return None;
                }
                if ch.is_ascii_hexdigit() {
                    saw_hex = true;
                }
            }
            None
        }
        _ => {
            let (close_idx, close) = chars.next()?;
            (close == '\'').then_some(1 + close_idx + 1)
        }
    }
}

struct OutDirCleanupGuard(PathBuf);

impl Drop for OutDirCleanupGuard {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

fn inline_test_lines(root: &Path, rel: &str) -> BTreeSet<usize> {
    let Ok(src) = fs::read_to_string(root.join(rel)) else {
        return BTreeSet::new();
    };
    inline_test_lines_src(&src)
}

fn inline_test_lines_src(src: &str) -> BTreeSet<usize> {
    let lines: Vec<&str> = src.lines().collect();
    let mut excluded = BTreeSet::new();
    let mut idx = 0usize;
    let mut lex = RustLexState::default();
    while idx < lines.len() {
        if lex.is_top_level()
            && lines[idx].trim() == "#[cfg(test)]"
            && let Some(next) = lines.get(idx + 1)
        {
            let nt = next.trim_start();
            if nt.starts_with("mod ") || nt.starts_with("pub mod ") || nt.starts_with("pub(") {
                if nt.trim_end().ends_with(';') && !nt.contains('{') {
                    lex.scan_line(lines[idx], |_| {});
                    lex.scan_line(next, |_| {});
                    excluded.insert(idx + 1);
                    excluded.insert(idx + 2);
                    idx += 2;
                    continue;
                }
                let mut depth = 0isize;
                let mut opened = false;
                for (j, line) in lines.iter().enumerate().skip(idx) {
                    excluded.insert(j + 1);
                    lex.scan_line(line, |b| {
                        if b == b'{' {
                            depth += 1;
                            opened = true;
                        } else if b == b'}' {
                            depth -= 1;
                        }
                    });
                    if opened && depth <= 0 {
                        idx = j + 1;
                        break;
                    }
                }
                if !opened || depth > 0 {
                    break;
                }
                continue;
            }
        }
        lex.scan_line(lines[idx], |_| {});
        idx += 1;
    }
    excluded
}

fn remove_profraw_files(dir: &Path) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let p = entry.path();
        if p.is_dir() {
            remove_profraw_files(&p);
        } else if p.extension().and_then(|e| e.to_str()) == Some("profraw") {
            let _ = fs::remove_file(&p);
        }
    }
}

fn repo_cache_slug(repo: &str) -> String {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for b in repo.as_bytes() {
        hash ^= u64::from(*b);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    format!("mesh-llm-{hash:016x}")
}

pub fn parse_lcov(lcov_text: &str, root: &Path) -> BTreeMap<String, BTreeMap<usize, u64>> {
    let mut hits: BTreeMap<String, BTreeMap<usize, u64>> = BTreeMap::new();
    let mut cur: Option<String> = None;
    for line in lcov_text.lines() {
        if let Some(sf) = line.strip_prefix("SF:") {
            let p = Path::new(sf.trim());
            let rel = p
                .strip_prefix(root)
                .unwrap_or(p)
                .to_string_lossy()
                .replace('\\', "/");
            cur = Some(rel.clone());
            hits.entry(rel).or_default();
        } else if let Some(da) = line.strip_prefix("DA:")
            && let Some(ref file) = cur
        {
            let mut parts = da.split(',');
            if let (Some(ln), Some(cnt)) = (
                parts.next().and_then(|s| s.parse::<usize>().ok()),
                parts.next().and_then(|s| s.parse::<u64>().ok()),
            ) {
                let entry = hits.entry(file.clone()).or_default();
                *entry.entry(ln).or_insert(0) += cnt;
            }
        }
    }
    hits
}

fn format_ranges(nums: impl IntoIterator<Item = usize>) -> String {
    let mut ranges: Vec<(usize, usize)> = Vec::new();
    for n in nums {
        if let Some(last) = ranges.last_mut()
            && n == last.1 + 1
        {
            last.1 = n;
        } else {
            ranges.push((n, n));
        }
    }
    ranges
        .into_iter()
        .map(|(a, b)| {
            if a == b {
                a.to_string()
            } else {
                format!("{a}-{b}")
            }
        })
        .collect::<Vec<_>>()
        .join(",")
}

pub fn cmd_coverage_live(root: &Path, raw_args: &[String]) -> Result<(), String> {
    let args = parse_args(raw_args)?;
    let home = env::var("HOME").unwrap_or_else(|_| ".".to_string());
    let cache_root = PathBuf::from(&home).join(".cache/mesh-dev-coverage-live");
    fs::create_dir_all(&cache_root).map_err(|e| format!("create cache dir: {e}"))?;

    let mesh_dir = match args.mesh_llm_dir {
        Some(dir) => {
            if args.mesh_llm_ref != "HEAD" {
                let head = git_output(&dir, &["rev-parse", "HEAD"])?;
                let wanted = git_output(&dir, &["rev-parse", &args.mesh_llm_ref])?;
                if head.trim() != wanted.trim() {
                    return Err(format!(
                        "--mesh-llm-dir {} is at HEAD {}, which does not match --mesh-llm-ref {} ({})",
                        dir.display(),
                        head.trim(),
                        args.mesh_llm_ref,
                        wanted.trim()
                    ));
                }
            }
            dir
        }
        None => {
            let dir = cache_root.join(repo_cache_slug(&args.mesh_llm_repo));
            if !dir.exists() {
                run(Command::new("git")
                    .args(["clone", "-q", &args.mesh_llm_repo])
                    .arg(&dir))?;
            } else {
                run(Command::new("git")
                    .current_dir(&dir)
                    .args(["fetch", "-q", "origin"]))?;
            }
            let remote_ref = format!("origin/{}^{{commit}}", args.mesh_llm_ref);
            let direct_ref = format!("{}^{{commit}}", args.mesh_llm_ref);
            let resolved = git_output(&dir, &["rev-parse", "--verify", &remote_ref])
                .or_else(|_| git_output(&dir, &["rev-parse", "--verify", &direct_ref]))?;
            run(Command::new("git").current_dir(&dir).args([
                "checkout",
                "-q",
                "--detach",
                resolved.trim(),
            ]))?;
            dir
        }
    };
    let mesh_dir = fs::canonicalize(&mesh_dir).unwrap_or(mesh_dir);

    run(Command::new("git").current_dir(&mesh_dir).args([
        "fetch",
        "-q",
        UPSTREAM_MESH_REPO,
        "main:refs/upstream-main",
        "--depth=300",
    ]))?;
    let dirty_rs = git_output(
        &mesh_dir,
        &[
            "status",
            "--porcelain",
            "--untracked-files=no",
            "--",
            "*.rs",
        ],
    )?;
    if !dirty_rs.trim().is_empty() {
        return Err(
            "mesh_dir has uncommitted *.rs changes; commit or stash them so diff and coverage match"
                .to_string(),
        );
    }
    let base = git_output(&mesh_dir, &["merge-base", "HEAD", "refs/upstream-main"])?;
    let base = base.trim();
    let diff = git_output(&mesh_dir, &["diff", "-U0", base, "HEAD", "--", "*.rs"])?;

    let gguf = cache_root.join("Qwen3-0.6B-Q4_K_M.gguf");
    if !gguf.exists() {
        let gguf_tmp = gguf.with_extension("gguf.part");
        let _ = fs::remove_file(&gguf_tmp);
        if let Err(err) = run(Command::new("curl")
            .args(["-fsSL", "-o"])
            .arg(&gguf_tmp)
            .arg(DEFAULT_GGUF_URL))
        {
            let _ = fs::remove_file(&gguf_tmp);
            return Err(err);
        }
        fs::rename(&gguf_tmp, &gguf).map_err(|e| format!("rename downloaded gguf: {e}"))?;
    }

    let run_nonce = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let out_dir = cache_root.join(format!("out-{}-{run_nonce}", std::process::id()));
    fs::create_dir_all(&out_dir).map_err(|e| format!("create out dir: {e}"))?;
    let out_dir_cleanup = OutDirCleanupGuard(out_dir.clone());
    let unit_lcov_path = out_dir.join("unit.lcov");
    let live_lcov_path = out_dir.join("live.lcov");

    let cov_env = parse_llvm_cov_env(&mesh_dir)?;
    let mut clean_cmd = Command::new("cargo");
    clean_cmd
        .current_dir(&mesh_dir)
        .args(["llvm-cov", "clean", "--workspace"]);
    for (k, v) in &cov_env {
        clean_cmd.env(k, v);
    }
    run(&mut clean_cmd)?;

    let mut collection_failures: Vec<String> = Vec::new();
    for pkg in ["mesh-llm-config", "mesh-llm-host-runtime"] {
        let mut t = Command::new("cargo");
        t.current_dir(&mesh_dir)
            .env("MESH_LLM_SKIP_UI", "1")
            .env("RUST_MIN_STACK", "8388608")
            .args(["test", "-p", pkg, "--lib"]);
        for (k, v) in &cov_env {
            t.env(k, v);
        }
        if let Err(err) = run(&mut t) {
            collection_failures.push(format!("unit tests ({pkg}): {err}"));
        }
    }

    let mut u_rep = Command::new("cargo");
    u_rep
        .current_dir(&mesh_dir)
        .args(["llvm-cov", "report", "--lcov", "--output-path"])
        .arg(&unit_lcov_path);
    for (k, v) in &cov_env {
        u_rep.env(k, v);
    }
    run(&mut u_rep)?;

    let cov_target = cov_env
        .iter()
        .find(|(k, _)| k == "CARGO_LLVM_COV_TARGET_DIR")
        .map(|(_, v)| PathBuf::from(v))
        .unwrap_or_else(|| mesh_dir.join("target"));
    // Remove unit-stage raw profiles while keeping instrumented binaries so live.lcov
    // reflects only hits from the live suite run.
    remove_profraw_files(&cov_target);

    let mut build_mesh = Command::new("cargo");
    build_mesh
        .current_dir(&mesh_dir)
        .env("MESH_LLM_SKIP_UI", "1")
        .args(["build", "-p", "mesh-llm", "--bin", "mesh-llm"]);
    for (k, v) in &cov_env {
        build_mesh.env(k, v);
    }
    run(&mut build_mesh)?;

    let mesh_bin = cov_target.join("debug/mesh-llm");

    let runtime_cache = cache_root.join("runtime-cache");
    fs::create_dir_all(&runtime_cache).map_err(|e| format!("create runtime cache: {e}"))?;
    let _ = run(Command::new(&mesh_bin)
        .args(["runtime", "install", "cpu", "--cache-dir"])
        .arg(&runtime_cache)
        .arg("--json"));

    // Build mesh-dev cleanly without llvm-cov instrumentation.
    let dev_target = PathBuf::from(&home).join(".cache/mesh-dev-target");
    let dev_target_str = dev_target.to_string_lossy().into_owned();
    run(Command::new("cargo").current_dir(root).args([
        "build",
        "--locked",
        "--release",
        "--bin",
        "mesh-dev",
        "--target-dir",
        &dev_target_str,
    ]))?;
    let mesh_dev_bin = dev_target.join("release/mesh-dev");

    let mut suite_cmd = Command::new(&mesh_dev_bin);
    suite_cmd
        .current_dir(root)
        .arg("test-suite")
        .args(&args.suites)
        .arg("--mesh-llm")
        .arg(&mesh_bin)
        .env("MESH_DEV_NATIVE_GGUF", &gguf)
        .env("MESH_LLM_NATIVE_RUNTIME_CACHE_DIR", &runtime_cache);
    for (k, v) in &cov_env {
        suite_cmd.env(k, v);
    }
    if let Err(err) = run(&mut suite_cmd) {
        collection_failures.push(format!("live suite run: {err}"));
    }

    let mut l_rep = Command::new("cargo");
    l_rep
        .current_dir(&mesh_dir)
        .args(["llvm-cov", "report", "--lcov", "--output-path"])
        .arg(&live_lcov_path);
    for (k, v) in &cov_env {
        l_rep.env(k, v);
    }
    run(&mut l_rep)?;

    let unit_text =
        fs::read_to_string(&unit_lcov_path).map_err(|e| format!("read unit.lcov: {e}"))?;
    let live_text =
        fs::read_to_string(&live_lcov_path).map_err(|e| format!("read live.lcov: {e}"))?;
    drop(out_dir_cleanup);
    let unit = parse_lcov(&unit_text, &mesh_dir);
    let live = parse_lcov(&live_text, &mesh_dir);
    let changed = parse_diff_added_lines(&diff);

    let fmt_pct = |a: usize, b: usize| -> String {
        if b == 0 {
            "  n/a".to_string()
        } else {
            format!("{:5.1}%", 100.0 * a as f64 / b as f64)
        }
    };

    println!(
        "{:<70} {:>5} {:>6} {:>6} {:>6}  uncovered",
        "file", "lines", "unit", "live", "both"
    );
    let mut tot = [0usize; 4];
    for (file, lines) in changed {
        if is_test_path(&file) {
            continue;
        }
        let skip = inline_test_lines(&mesh_dir, &file);
        let u_map = unit.get(&file);
        let l_map = live.get(&file);
        let inst: BTreeSet<usize> = lines
            .difference(&skip)
            .copied()
            .filter(|n| {
                u_map.is_some_and(|m| m.contains_key(n)) || l_map.is_some_and(|m| m.contains_key(n))
            })
            .collect();
        if inst.is_empty() {
            continue;
        }
        let u_hit: BTreeSet<usize> = inst
            .iter()
            .copied()
            .filter(|n| u_map.and_then(|m| m.get(n)).copied().unwrap_or(0) > 0)
            .collect();
        let l_hit: BTreeSet<usize> = inst
            .iter()
            .copied()
            .filter(|n| l_map.and_then(|m| m.get(n)).copied().unwrap_or(0) > 0)
            .collect();
        let both: BTreeSet<usize> = u_hit.union(&l_hit).copied().collect();
        let miss: Vec<usize> = inst.difference(&both).copied().collect();
        let short = if file.len() > 70 {
            &file[file.len() - 70..]
        } else {
            &file
        };
        println!(
            "{:<70} {:>5} {:>6} {:>6} {:>6}  {}",
            short,
            inst.len(),
            fmt_pct(u_hit.len(), inst.len()),
            fmt_pct(l_hit.len(), inst.len()),
            fmt_pct(both.len(), inst.len()),
            format_ranges(miss),
        );
        tot[0] += inst.len();
        tot[1] += u_hit.len();
        tot[2] += l_hit.len();
        tot[3] += both.len();
    }
    println!(
        "{:<70} {:>5} {:>6} {:>6} {:>6}",
        "TOTAL changed, instrumentable, non-test lines",
        tot[0],
        fmt_pct(tot[1], tot[0]),
        fmt_pct(tot[2], tot[0]),
        fmt_pct(tot[3], tot[0]),
    );
    if !collection_failures.is_empty() {
        return Err(format!(
            "coverage collection failed: {}",
            collection_failures.join("; ")
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_diff_and_lcov_and_formats_ranges() {
        let diff = "\
+++ b/mesh/src/foo.rs
@@ -10,0 +11,3 @@
+line11
+line12
+line13
";
        let added = parse_diff_added_lines(diff);
        assert_eq!(added["mesh/src/foo.rs"], BTreeSet::from([11, 12, 13]));

        let root = Path::new("/repo");
        let lcov = "SF:/repo/mesh/src/foo.rs\nDA:11,1\nDA:12,0\nDA:13,2\nend_of_record\n";
        let parsed = parse_lcov(lcov, root);
        assert_eq!(parsed["mesh/src/foo.rs"][&11], 1);
        assert_eq!(parsed["mesh/src/foo.rs"][&12], 0);
        assert_eq!(format_ranges([11, 12, 15, 17, 18]), "11-12,15,17-18");
    }

    #[test]
    fn inline_test_scanner_handles_continuations_and_inter_module_comments() {
        let src = "\
pub fn pair<'a>(s: &'a str) -> (char, char, u8) { let _ = s; ('é','\"', b'\"') }
macro_rules! ignore_lt { ($lt:lifetime $s:literal) => {}; }
ignore_lt!('r\"\\\"\");
#[cfg(test)]
mod first_tests {
    const CONT: &str = \"\\
\";
    const UNICODE_CHAR: char = '\\u{1F600}';
} /* trailing block comment
still inside comment */
#[cfg(test)]
mod second_tests {
    #[test]
    fn ok() {}
}
pub fn production() -> u8 { 1 }
";
        let excluded = inline_test_lines_src(src);
        assert!(!excluded.contains(&1));
        assert!(!excluded.contains(&3));
        assert!(excluded.contains(&4));
        assert!(excluded.contains(&9));
        assert!(!excluded.contains(&10));
        assert!(excluded.contains(&11));
        assert!(excluded.contains(&15));
        assert!(
            !excluded.contains(&16),
            "production line must not be excluded: {excluded:?}"
        );
    }

    #[test]
    fn out_dir_cleanup_guard_removes_directory_on_drop() {
        let dir = env::temp_dir().join(format!("mesh-dev-xtask-guard-test-{}", std::process::id()));
        fs::create_dir_all(&dir).expect("create temp dir");
        fs::write(dir.join("unit.lcov"), "SF:foo\n").expect("write dummy file");
        {
            let _guard = OutDirCleanupGuard(dir.clone());
            assert!(dir.exists());
        }
        assert!(!dir.exists());
    }
}
