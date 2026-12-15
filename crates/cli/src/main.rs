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
}

#[derive(Subcommand)]
enum StoreCommand {
    /// Check the indexed blobs against their recorded sizes and SHA-256 digests.
    Verify,
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    let result = match cli.command {
        Command::Store(StoreCommand::Verify) => threadline_store::verify(cli.store),
    };
    match result {
        Ok(report) if report.problems.is_empty() => {
            println!("Verified indexed blobs: {}", report.checked);
            ExitCode::SUCCESS
        }
        Ok(report) => {
            for problem in report.problems {
                eprintln!("{problem}");
            }
            ExitCode::FAILURE
        }
        Err(error) => {
            eprintln!("{error:#}");
            ExitCode::FAILURE
        }
    }
}
