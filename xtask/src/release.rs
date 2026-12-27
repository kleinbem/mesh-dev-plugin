//! Version synchronization, LoC ceiling check, and version bump commands.

use std::fs;
use std::path::Path;
use std::process::{Command, Stdio};

use crate::run;

pub(crate) fn extract_toml_version(text: &str) -> Option<String> {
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

pub(crate) fn read_manifest_version(root: &Path, rel: &str) -> Result<String, String> {
    let text =
        fs::read_to_string(root.join(rel)).map_err(|e| format!("failed to read {rel}: {e}"))?;
    extract_toml_version(&text).ok_or_else(|| format!("version field not found in {rel}"))
}

pub(crate) fn cmd_check_versions(root: &Path) -> Result<(), String> {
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

pub(crate) fn count_lines(bytes: &[u8]) -> usize {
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

pub(crate) fn cmd_check_loc(root: &Path) -> Result<(), String> {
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

pub(crate) fn is_valid_semver(ver: &str) -> bool {
    let parts: Vec<&str> = ver.split('.').collect();
    parts.len() == 3
        && parts.iter().all(|p| {
            !p.is_empty()
                && p.bytes().all(|b| b.is_ascii_digit())
                && (*p == "0" || !p.starts_with('0'))
                && p.parse::<u64>().is_ok()
        })
}

pub(crate) fn replace_line_prefix(
    text: &str,
    prefix: &str,
    suffix: &str,
    new_val: &str,
) -> Option<String> {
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

pub(crate) fn cmd_bump(root: &Path, ver: &str) -> Result<(), String> {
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
