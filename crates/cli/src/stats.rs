use std::io::{self, Write};
use std::path::Path;

use threadline_store::{ConversationCounts, UsageTotals};

use crate::escape_controls;

pub fn store(root: &Path, day: Option<&str>) -> anyhow::Result<()> {
    let mut stdout = io::stdout().lock();
    if let Some(day) = day {
        write_usage(&mut stdout, &threadline_store::day_usage(root, day)?)?;
    } else {
        let stats = threadline_store::store_stats(root)?;
        for (name, count) in [
            ("sessions", stats.sessions),
            ("sections", stats.sections),
            ("context entries", stats.context_entries),
            ("blobs", stats.blobs),
            ("blob bytes", stats.blob_bytes),
        ] {
            writeln!(stdout, "{name}\t{count}")?;
        }
        write_counts(&mut stdout, &stats.counts)?;
        write_usage(&mut stdout, &stats.usage)?;
    }
    stdout.flush()?;
    Ok(())
}

pub fn session(root: &Path, session_id: &str) -> anyhow::Result<()> {
    let stats = threadline_store::session_stats(root, session_id)?;
    let mut stdout = io::stdout().lock();
    write_counts(&mut stdout, &stats.counts)?;
    write_usage(&mut stdout, &stats.usage)?;
    stdout.flush()?;
    Ok(())
}

fn write_counts(out: &mut impl Write, counts: &ConversationCounts) -> io::Result<()> {
    for (name, count) in [
        ("turns", counts.turns),
        ("steps", counts.steps),
        ("tool calls", counts.tool_calls),
        ("recalled tool calls", counts.recalled_tool_calls),
        ("tool results", counts.tool_results),
    ] {
        writeln!(out, "{name}\t{count}")?;
    }
    Ok(())
}

fn write_usage(out: &mut impl Write, usage: &UsageTotals) -> io::Result<()> {
    writeln!(out, "responses\t{}", usage.responses)?;
    writeln!(
        out,
        "responses without usage\t{}",
        usage.responses_without_usage
    )?;
    for (name, count) in [
        ("prompt tokens", usage.prompt_tokens),
        ("completion tokens", usage.completion_tokens),
        ("total tokens", usage.total_tokens),
        ("reasoning tokens", usage.reasoning_tokens),
        ("cached tokens", usage.cached_tokens),
        ("cache write tokens", usage.cache_write_tokens),
    ] {
        let count = count.map(|n| n.to_string());
        writeln!(out, "{name}\t{}", count.as_deref().unwrap_or("-"))?;
    }
    for model in &usage.models {
        let name = model.served_model.as_deref().unwrap_or("-");
        writeln!(
            out,
            "model responses\t{}\t{}",
            escape_controls(name),
            model.responses
        )?;
    }
    Ok(())
}
