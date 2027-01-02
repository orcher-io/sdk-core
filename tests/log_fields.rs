//! Every value written into a log field with `%` goes through `LogText`, so
//! that a line break in an id, a name or an error's text can never end a log
//! line. A new `field = %value` or `%value` fails here until it is wrapped.

use std::path::{Path, PathBuf};

fn rust_files(dir: &Path, found: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, found);
        } else if path.extension().is_some_and(|e| e == "rs") {
            found.push(path);
        }
    }
}

/// Whether `line` has a field displayed with `%` and not wrapped: `name =
/// %value`, or the short `%value` as an argument of its own.
fn bare_field(line: &str) -> bool {
    for (at, _) in line.match_indices('%') {
        let value = &line[at + 1..];
        let before = line[..at].trim_end();
        let wrapped =
            value.starts_with("LogText(") || value.starts_with("crate::log_text::LogText(");
        let named = before.ends_with('=') && !before.ends_with("==") && !before.ends_with("!=");
        let short = (before.is_empty() || before.ends_with('(') || before.ends_with(','))
            && value
                .bytes()
                .next()
                .is_some_and(|b| b.is_ascii_lowercase() || b == b'_');
        if (named || short) && !wrapped {
            return true;
        }
    }
    false
}

#[test]
fn every_displayed_log_field_is_escaped() {
    let src = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&src, &mut files);
    let mut bare = Vec::new();
    for file in files {
        let text = std::fs::read_to_string(&file).unwrap();
        for (number, line) in text.lines().enumerate() {
            let code = line.trim_start();
            if code.starts_with("//") {
                continue;
            }
            if bare_field(line) {
                bare.push(format!("{}:{}: {}", file.display(), number + 1, code));
            }
        }
    }
    assert!(
        bare.is_empty(),
        "wrap these log fields in LogText:\n{}",
        bare.join("\n")
    );
}

#[test]
fn the_check_finds_both_forms() {
    assert!(bare_field("    workflow_id = %id,"));
    assert!(bare_field("tracing::warn!(%error, \"failed\");"));
    assert!(bare_field("    %error,"));
    assert!(!bare_field("    workflow_id = %LogText(&id),"));
    assert!(!bare_field("    attempt,"));
    assert!(!bare_field("\"50% of the budget\""));
}
