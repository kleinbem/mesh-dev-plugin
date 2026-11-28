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

fn cmd_check_loc(root: &Path) -> Result<(), String> {
    let out = Command::new("git")
        .current_dir(root)
        .args(["ls-files", "*.rs", "*.sh"])
        .output()
        .map_err(|e| format!("git ls-files failed: {e}"))?;
    if !out.status.success() {
        return Err("git ls-files returned non-zero status".to_string());
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let mut bad = Vec::new();
    for rel in stdout.lines().filter(|l| !l.is_empty()) {
        let path = root.join(rel);
        let Ok(bytes) = fs::read(&path) else {
            continue;
        };
        let lines = count_lines(&bytes);
        if lines > 2000 {
            bad.push((lines, rel.to_string()));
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

fn cmd_preflight(root: &Path) -> Result<(), String> {
    cmd_check_versions(root)?;
    cmd_check_loc(root)?;
    run_in(root, "cargo", &["fmt", "--all", "--", "--check"])?;
    run_in(root, "nix", &["fmt", "--", "--ci"])?;
    if Command::new("nix-check-workarounds")
        .arg("--version")
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .is_ok()
    {
        run_in(root, "nix-check-workarounds", &["."])?;
    } else {
        eprintln!("note: nix-check-workarounds not on PATH; skipping workaround-link check");
    }
    Ok(())
}

fn cmd_fmt(root: &Path) -> Result<(), String> {
    run_in(root, "cargo", &["fmt", "--all"])?;
    run_in(root, "nix", &["fmt"])
}

fn idle_cargo(root: &Path, args: &[&str]) -> Command {
    let home = env::var("HOME").unwrap_or_else(|_| ".".to_string());
    let target_dir =
        env::var("CARGO_TARGET_DIR").unwrap_or_else(|_| format!("{home}/.cache/mesh-dev-target"));
    let mut cmd = Command::new("chrt");
    cmd.current_dir(root)
        .env("CARGO_TARGET_DIR", target_dir)
        .args(["--idle", "0", "ionice", "-c3", "cargo"])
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
    let target_dir = env::var("CARGO_TARGET_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|_| root.join("target"));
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
}
