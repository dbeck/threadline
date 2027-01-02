//! Short views of long text for the log.

/// Bytes shown at the start, at the cursor and at the end.
const WINDOW: usize = 100;

/// Display windows over the assembled stream: start, current chunk head,
/// stream end. Ranges that meet or overlap merge into one; the result is
/// the minimal set of disjoint ranges covering all three windows.
fn window_segments(assembled: &str, cursor: usize) -> Vec<(usize, usize)> {
    let len = assembled.len();
    if len == 0 {
        return Vec::new();
    }
    let cursor = cursor.min(len);
    let mut ranges = [
        (0, WINDOW.min(len)),
        (cursor, (cursor + WINDOW).min(len)),
        (len.saturating_sub(WINDOW), len),
    ];
    ranges.sort_unstable();
    let mut merged: Vec<(usize, usize)> = Vec::with_capacity(3);
    for (a, b) in ranges {
        if a >= b {
            continue;
        }
        match merged.last_mut() {
            Some(last) if a <= last.1 => last.1 = last.1.max(b),
            _ => merged.push((a, b)),
        }
    }
    merged
}

/// Slice `s` at byte offsets, snapping inward to UTF-8 boundaries.
fn slice_snapped(s: &str, start: usize, end: usize) -> &str {
    let mut a = start.min(s.len());
    while a > 0 && !s.is_char_boundary(a) {
        a -= 1;
    }
    let mut b = end.min(s.len());
    while b > a && !s.is_char_boundary(b) {
        b -= 1;
    }
    &s[a..b]
}

/// Escape control characters; printable text (including non-ASCII) stays
/// readable.
fn escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            '\\' => out.push_str("\\\\"),
            c if c.is_control() => out.extend(c.escape_default()),
            c => out.push(c),
        }
    }
    out
}

/// Render the display windows of an assembled stream, joined by `...`
/// between disjoint segments.
pub(super) fn render(assembled: &str, cursor: usize) -> String {
    window_segments(assembled, cursor)
        .iter()
        .map(|&(a, b)| escape(slice_snapped(assembled, a, b)))
        .collect::<Vec<_>>()
        .join("...")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn segments(s: &str, cursor: usize) -> Vec<(usize, usize)> {
        window_segments(s, cursor)
    }

    #[test]
    fn short_stream_is_one_segment() {
        assert_eq!(segments("proxied-ok", 0), vec![(0, 10)]);
    }

    #[test]
    fn empty_stream_has_no_segments() {
        assert_eq!(segments("", 0), Vec::<(usize, usize)>::new());
    }

    #[test]
    fn long_stream_with_distant_cursor_gives_three_segments() {
        let s = "x".repeat(1000);
        assert_eq!(segments(&s, 400), vec![(0, 100), (400, 500), (900, 1000)]);
    }

    #[test]
    fn cursor_inside_start_window_merges() {
        let s = "x".repeat(300);
        assert_eq!(segments(&s, 40), vec![(0, 140), (200, 300)]);
    }

    #[test]
    fn touching_windows_merge_into_continuous_stream() {
        let s = "x".repeat(150);
        assert_eq!(segments(&s, 0), vec![(0, 150)]);
    }

    #[test]
    fn cursor_at_end_merges_with_end_window() {
        let s = "x".repeat(250);
        assert_eq!(segments(&s, 240), vec![(0, 100), (150, 250)]);
    }

    #[test]
    fn render_joins_disjoint_segments_with_separator() {
        let s = format!("{}{}{}", "a".repeat(100), "b".repeat(100), "c".repeat(100));
        let rendered = render(&s, 150);
        let parts: Vec<&str> = rendered.split("...").collect();
        assert_eq!(parts.len(), 2);
        assert!(parts[0].chars().all(|c| c == 'a'));
        assert_eq!(parts[1], format!("{}{}", "b".repeat(50), "c".repeat(100)));
    }

    #[test]
    fn render_escapes_control_characters() {
        assert_eq!(render("line1\nline2\ttab", 0), "line1\\nline2\\ttab");
    }

    #[test]
    fn render_keeps_printable_unicode() {
        assert_eq!(render("没找到对象", 0), "没找到对象");
    }

    #[test]
    fn slicing_never_splits_multibyte_characters() {
        let s = format!("{}{}", "x".repeat(60), "é".repeat(50));
        let rendered = render(&s, 0);
        assert!(!rendered.contains('\u{FFFD}'));
    }
}
