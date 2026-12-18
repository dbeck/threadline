use unicode_normalization::UnicodeNormalization;

/// The canonical content of a call: its name and complete argument value.
/// Valid JSON arguments use a deterministic representation, so formatting
/// and object-key order do not change the hash. Invalid arguments still
/// undergo the same text normalization as other messages.
pub fn call(name: &str, arguments: &str) -> String {
    let arguments = serde_json::from_str::<serde_json::Value>(arguments)
        .and_then(|value| serde_json::to_string(&value))
        .unwrap_or_else(|_| arguments.to_string());
    canonical(&format!("{name}\n{arguments}"))
}

pub fn canonical(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut chars = text.chars().peekable();
    while let Some(c) = chars.next() {
        match c {
            '\r' => {
                if chars.peek() == Some(&'\n') {
                    chars.next();
                }
                out.push('\n');
            }
            other => out.push(other),
        }
    }
    let trimmed = out.trim_end();
    if trimmed.is_empty() {
        return String::new();
    }
    trimmed.nfc().collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn call_json_formatting_and_key_order_do_not_change_the_content() {
        let spaced = call("read", r#"{"path": "a.txt", "limit": 130}"#);
        let compact = call("read", r#"{"limit":130,"path":"a.txt"}"#);
        assert_eq!(spaced, compact);
        assert_eq!(spaced, "read\n{\"limit\":130,\"path\":\"a.txt\"}");
    }

    #[test]
    fn call_json_values_stay_complete_and_distinct() {
        assert_eq!(
            call("bash", r#"{"command": "printf 'a  b'"}"#),
            "bash\n{\"command\":\"printf 'a  b'\"}"
        );
        assert_ne!(
            call("read", r#"{"path":"a.txt"}"#),
            call("read", r#"{"path":"b.txt"}"#)
        );
    }

    #[test]
    fn invalid_call_json_stays_verbatim() {
        assert_eq!(call("read", r#"{"path":"#), "read\n{\"path\":");
    }

    #[test]
    fn line_endings_become_lf() {
        assert_eq!(canonical("a\r\nb"), "a\nb");
        assert_eq!(canonical("a\rb"), "a\nb");
        assert_eq!(canonical("a\nb"), "a\nb");
    }

    #[test]
    fn trailing_whitespace_is_removed() {
        assert_eq!(canonical("a\n"), "a");
        assert_eq!(canonical("a  \n\t"), "a");
        assert_eq!(canonical("a"), "a");
    }

    #[test]
    fn leading_and_inner_whitespace_survive() {
        assert_eq!(canonical("  a  b  "), "  a  b");
        assert_eq!(canonical("a\n  b"), "a\n  b");
    }

    #[test]
    fn an_empty_text_stays_empty() {
        assert_eq!(canonical(""), "");
        assert_eq!(canonical("\n\n  "), "");
    }

    #[test]
    fn the_form_is_idempotent() {
        for text in ["a\r\nb", "a\n", "  a  b  ", "", "a\n\n\n"] {
            let once = canonical(text);
            assert_eq!(canonical(&once), once, "not idempotent for {text:?}");
        }
    }

    #[test]
    fn different_texts_stay_different() {
        assert_ne!(canonical("a"), canonical("a b"));
        assert_ne!(canonical("a"), canonical("b"));
    }

    #[test]
    fn unicode_is_normalized() {
        // "e" followed by a combining acute accent, and the precomposed
        // form, are the same text.
        let decomposed = "e\u{0301}";
        let precomposed = "\u{00e9}";
        assert_ne!(decomposed, precomposed);
        assert_eq!(canonical(decomposed), canonical(precomposed));
    }
}
