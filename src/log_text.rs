//! Text from outside core, such as a workflow's error or a queue's name, as
//! it goes into a log line: kept to one line, so it cannot end the line or
//! start one that looks like core's own.
//!
//! Control characters and the Unicode line and paragraph separators become
//! escapes: `\n`, `\r` and `\t` keep their short forms, the rest become
//! `\uXXXX`, as the Rust, Python, TypeScript and Java SDKs write them.
//! Nothing else changes, backslashes included.

use std::borrow::Cow;
use std::fmt::{self, Display, Write};

/// The most characters of such text a log message carries.
pub(crate) const MAX_CHARS: usize = 1_000;

/// A value written into a log line with its line-breaking characters as
/// escapes. It writes to the formatter as it goes, so it costs nothing when
/// the line is not logged.
pub(crate) struct LogText<T>(pub T);

impl<T: Display> Display for LogText<T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(Escaping(f), "{}", self.0)
    }
}

/// Whether `c` ends a line for some reader: a control character, or a line
/// or paragraph separator, which some log viewers break at.
fn breaks(c: char) -> bool {
    c.is_control() || c == '\u{2028}' || c == '\u{2029}'
}

/// Writes what it is given to the inner writer, escaping as it goes.
struct Escaping<W>(W);

impl<W: Write> Write for Escaping<W> {
    fn write_str(&mut self, s: &str) -> fmt::Result {
        let mut plain = 0;
        for (at, c) in s.char_indices() {
            if !breaks(c) {
                continue;
            }
            self.0.write_str(&s[plain..at])?;
            match c {
                '\n' => self.0.write_str("\\n")?,
                '\r' => self.0.write_str("\\r")?,
                '\t' => self.0.write_str("\\t")?,
                c => write!(self.0, "\\u{:04X}", c as u32)?,
            }
            plain = at + c.len_utf8();
        }
        self.0.write_str(&s[plain..])
    }
}

/// `text` as [`LogText`] writes it, and cut after [`MAX_CHARS`] characters
/// with a note of how many more there were: for text of any length, such as
/// an error, put into a message.
pub(crate) fn one_line(text: &str) -> Cow<'_, str> {
    let long = text.chars().nth(MAX_CHARS).is_some();
    if !long && !text.chars().any(breaks) {
        return Cow::Borrowed(text);
    }
    let kept = text
        .char_indices()
        .nth(MAX_CHARS)
        .map_or(text, |(at, _)| &text[..at]);
    let mut out = String::with_capacity(kept.len() + 32);
    let _ = Escaping(&mut out).write_str(kept);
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
    fn line_breaks_and_tabs_get_their_short_escapes() {
        assert_eq!(
            LogText("order-1\nTask failed: other").to_string(),
            "order-1\\nTask failed: other"
        );
        assert_eq!(LogText("a\r\nb\tc").to_string(), "a\\r\\nb\\tc");
    }

    #[test]
    fn other_control_characters_and_separators_become_u_escapes() {
        assert_eq!(
            LogText("a\u{0}b\u{1b}c\u{7f}d\u{85}e\u{2028}f\u{2029}").to_string(),
            "a\\u0000b\\u001Bc\\u007Fd\\u0085e\\u2028f\\u2029"
        );
    }

    #[test]
    fn everything_else_is_left_as_it_is() {
        assert_eq!(
            LogText("ordre-ø 注文 \\n \"x\"").to_string(),
            "ordre-ø 注文 \\n \"x\""
        );
        assert_eq!(LogText(42).to_string(), "42");
        assert!(matches!(one_line("plain text, ünïcode"), Cow::Borrowed(_)));
    }

    #[test]
    fn a_message_text_is_one_line_and_cut() {
        assert_eq!(
            one_line("out of stock\nERROR fake line\u{1b}[31m"),
            "out of stock\\nERROR fake line\\u001B[31m"
        );
        let text = "é".repeat(MAX_CHARS + 5);
        let cut = one_line(&text);
        assert!(cut.starts_with(&"é".repeat(MAX_CHARS)));
        assert!(cut.ends_with("… (5 more characters)"));
        assert_eq!(one_line(&"a".repeat(MAX_CHARS)).len(), MAX_CHARS);
    }
}
