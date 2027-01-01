//! Text from outside core, such as a workflow's error or a queue's name, put
//! into a log message: kept to one line and a bounded length, so it cannot
//! make a log line that looks like core's own. Values in fields are for the
//! logger to escape.

use std::borrow::Cow;
use std::fmt::Write;

/// The most characters of such text a log message carries.
pub(crate) const MAX_CHARS: usize = 1_000;

/// `text` with each control character, line breaks included, written as its
/// escape (`\n`, `\u{1b}`), and cut after [`MAX_CHARS`] characters with a
/// note of how many more there were.
pub(crate) fn one_line(text: &str) -> Cow<'_, str> {
    let long = text.chars().nth(MAX_CHARS).is_some();
    if !long && !text.chars().any(char::is_control) {
        return Cow::Borrowed(text);
    }
    let mut out = String::with_capacity(text.len().min(MAX_CHARS * 2));
    for c in text.chars().take(MAX_CHARS) {
        if c.is_control() {
            out.extend(c.escape_default());
        } else {
            out.push(c);
        }
    }
    if long {
        let more = text.chars().count() - MAX_CHARS;
        let _ = write!(out, "… ({more} more characters)");
    }
    Cow::Owned(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_line_break_stays_in_the_line() {
        assert_eq!(
            one_line("out of stock\nERROR fake line\r\u{1b}[31m"),
            "out of stock\\nERROR fake line\\r\\u{1b}[31m"
        );
        assert!(matches!(one_line("plain text, ünïcode"), Cow::Borrowed(_)));
    }

    #[test]
    fn long_text_is_cut() {
        let text = "é".repeat(MAX_CHARS + 5);
        let cut = one_line(&text);
        assert!(cut.starts_with(&"é".repeat(MAX_CHARS)));
        assert!(cut.ends_with("… (5 more characters)"));
        assert_eq!(one_line(&"a".repeat(MAX_CHARS)).len(), MAX_CHARS);
    }
}
