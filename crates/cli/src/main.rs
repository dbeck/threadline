use std::io::{self, Write};
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{Parser, Subcommand};

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Directory of the capture store.
    #[arg(long, value_name = "DIR")]
    store: PathBuf,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    #[command(subcommand)]
    Store(StoreCommand),
    #[command(subcommand)]
    Step(StepCommand),
    #[command(subcommand)]
    Turn(TurnCommand),
}

#[derive(Subcommand)]
enum StoreCommand {
    /// Check the indexed blobs against their recorded sizes and SHA-256 digests.
    Verify,
}

#[derive(Subcommand)]
enum StepCommand {
    /// List references for the 20 most recent steps with content hashes.
    List,
    /// Write the verified bytes of a referenced step to stdout.
    Content { reference: String },
}

#[derive(Subcommand)]
enum TurnCommand {
    /// List recorded turns, newest first.
    List {
        /// Match the recorded turn kind.
        #[arg(long)]
        kind: Option<String>,
        /// Match the recorded lifecycle status.
        #[arg(long)]
        status: Option<String>,
        /// Maximum number of matching turns.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
    /// List all steps in the turn containing a referenced step.
    Steps {
        #[arg(long, value_name = "REFERENCE")]
        from_step: String,
    },
}

fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    match cli.command {
        Command::Store(StoreCommand::Verify) => {
            let report = threadline_store::verify(cli.store)?;
            if report.problems.is_empty() {
                println!("Verified indexed blobs: {}", report.checked);
            } else {
                for problem in report.problems {
                    eprintln!("{problem}");
                }
                return Ok(ExitCode::FAILURE);
            }
        }
        Command::Step(StepCommand::List) => {
            let references = threadline_store::list_step_references(cli.store)?;
            let mut stdout = io::stdout().lock();
            for reference in references {
                writeln!(stdout, "{reference}")?;
            }
            stdout.flush()?;
        }
        Command::Step(StepCommand::Content { reference }) => {
            let bytes = threadline_store::read_step_content(cli.store, &reference)?;
            let mut stdout = io::stdout().lock();
            stdout.write_all(&bytes)?;
            stdout.flush()?;
        }
        Command::Turn(TurnCommand::List {
            kind,
            status,
            limit,
        }) => {
            let turns =
                threadline_store::list_turns(cli.store, kind.as_deref(), status.as_deref(), limit)?;
            let mut stdout = io::stdout().lock();
            for turn in turns {
                writeln!(
                    stdout,
                    "{}\t{}\t{}\t{}\t{}",
                    turn.turn_id, turn.session_id, turn.seq, turn.kind, turn.status
                )?;
            }
            stdout.flush()?;
        }
        Command::Turn(TurnCommand::Steps { from_step }) => {
            let turn = threadline_store::turn_steps_from_step(cli.store, &from_step)?;
            let mut stdout = io::stdout().lock();
            for step in turn.steps {
                let seq = step.seq.map(|n| n.to_string());
                writeln!(
                    stdout,
                    "{}\t{}\t{}",
                    seq.as_deref().unwrap_or("-"),
                    step.kind,
                    step.content_reference.as_deref().unwrap_or("-")
                )?;
            }
            stdout.flush()?;
        }
    }
    Ok(ExitCode::SUCCESS)
}

fn main() -> ExitCode {
    match run(Cli::parse()) {
        Ok(code) => code,
        Err(error) => {
            eprintln!("{error:#}");
            ExitCode::FAILURE
        }
    }
}
