//! Diff, Rust inline-test lexer, and LCOV parsing helpers for live coverage.

use std::collections::{BTreeMap, BTreeSet};
use std::fs;
use std::path::Path;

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

pub(crate) fn is_test_path(path: &str) -> bool {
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

pub(crate) fn inline_test_lines(root: &Path, rel: &str) -> BTreeSet<usize> {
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

pub(crate) fn format_ranges(nums: impl IntoIterator<Item = usize>) -> String {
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
}
