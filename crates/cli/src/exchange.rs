use std::io::{self, Write};
use std::path::Path;

use anyhow::Result;
use clap::Subcommand;
use threadline_store::raw::{
    RawDirection, RawExchangeSummary, RawOutcome, list_raw_exchanges, parse_exchange_id,
    raw_exchange_events, write_raw_exchange_content, write_raw_exchange_content_with,
};
use uuid::Uuid;

#[derive(Subcommand)]
pub(super) enum ExchangeCommand {
    /// List recorded exchanges, newest first.
    List {
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
    /// Write one JSON line per recorded event in sequence order.
    Show {
        #[arg(long, value_name = "UUID", value_parser = parse_exchange_id)]
        exchange_id: Uuid,
    },
    /// Write the verified bytes of a request or response to stdout.
    Content {
        #[arg(long, value_name = "UUID", value_parser = parse_exchange_id)]
        exchange_id: Uuid,
        #[arg(long, value_name = "request|response")]
        direction: RawDirection,
        /// Remove HTTP content encodings, including stacked encodings.
        #[arg(long)]
        decode: bool,
        /// Return an incomplete body. Decoding still requires complete encoded streams.
        #[arg(long)]
        allow_partial: bool,
    },
}

pub(super) fn run(store: &Path, command: ExchangeCommand) -> Result<()> {
    let mut stdout = io::stdout().lock();
    match command {
        ExchangeCommand::List { limit } => {
            for summary in list_raw_exchanges(store, limit)? {
                write_summary(&mut stdout, summary)?;
            }
        }
        ExchangeCommand::Show { exchange_id } => {
            for event in raw_exchange_events(store, exchange_id)? {
                serde_json::to_writer(&mut stdout, &event)?;
                writeln!(stdout)?;
            }
        }
        ExchangeCommand::Content {
            exchange_id,
            direction,
            allow_partial,
            decode,
        } => {
            let complete = if decode {
                write_raw_exchange_content_with(
                    store,
                    exchange_id,
                    direction,
                    allow_partial,
                    &mut stdout,
                    threadline_capture::decode::writer,
                )?
            } else {
                write_raw_exchange_content(
                    store,
                    exchange_id,
                    direction,
                    allow_partial,
                    &mut stdout,
                )?
            };
            stdout.flush()?;
            if !complete {
                eprintln!(
                    "exchange {exchange_id} {direction} body is incomplete; returning observed prefix"
                );
            }
            return Ok(());
        }
    }
    stdout.flush()?;
    Ok(())
}

fn write_summary(out: &mut impl Write, summary: RawExchangeSummary) -> io::Result<()> {
    let (outcome, detail, proxy_status) = match &summary.outcome {
        RawOutcome::Completed => ("completed", "-", None),
        RawOutcome::Interrupted => ("interrupted", "-", None),
        RawOutcome::Failed {
            cause,
            proxy_status,
        } => ("failed", cause.as_str(), *proxy_status),
    };
    let status = |value: Option<u16>| value.map_or_else(|| "-".to_owned(), |n| n.to_string());
    writeln!(
        out,
        "{}\t{}\t{}\t{}\t{outcome}\t{detail}\t{}\t{}\t{}\t{}\t{}",
        summary.exchange_id,
        summary.started_ts_us,
        summary.method,
        summary.path.as_deref().unwrap_or("-"),
        status(summary.provider_status),
        status(proxy_status),
        summary.request_bytes,
        summary.response_bytes,
        if summary.request_complete {
            "yes"
        } else {
            "no"
        }
    )
}
