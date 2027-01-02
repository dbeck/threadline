use std::io::{self, Write};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;

use clap::{CommandFactory, Parser, Subcommand, error::ErrorKind};
use threadline_capture::InlineThinking;

mod browser;
mod exchange;
mod proxy;
mod script;
mod stats;
mod turn;

const UI_ADDR: &str = "127.0.0.1:8788";

#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Directory of the capture store.
    #[arg(long, global = true, value_name = "DIR")]
    store: Option<PathBuf>,
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Forward HTTP requests. With --store <DIR>, record conversations too.
    #[command(after_help = r"Example with a local model server and the Anthropic API

  threadline proxy --store ./conversation \
    --route 127.0.0.1:8787=http://127.0.0.1:11434 \
    --route 127.0.0.1:8790=https://api.anthropic.com")]
    Proxy {
        /// Repeat --route to serve several listeners. PROTOCOL is auto, openai, anthropic or raw.
        /// The default auto selects OpenAI chat or Anthropic Messages by the request path.
        /// raw records no conversations.
        #[arg(long = "route", required = true, value_name = "[PROTOCOL=]LISTEN=URL")]
        routes: Vec<String>,
        /// Retain transport events and original body bytes on every route. Requires --store.
        /// Stored conversations can contain sensitive data even without --raw.
        #[arg(long)]
        raw: bool,
        /// How to record reasoning inside the text of OpenAI answers. Requires --store.
        /// With auto, the default, text between <think> and </think> is reasoning.
        /// With always, text is reasoning until a closing tag, even if none arrives.
        /// With never, tags are ordinary text.
        #[arg(long, value_name = "MODE")]
        inline_thinking: Option<InlineThinking>,
        /// Also serve local web pages that show the recorded conversations. Requires --store.
        /// ADDR is a loopback address, 127.0.0.1:8788 by default.
        #[arg(long, value_name = "ADDR", num_args = 0..=1, default_missing_value = UI_ADDR, value_parser = browser::ui_addr)]
        ui: Option<SocketAddr>,
        /// Run a Rhai script that receives the traffic and the recorded conversation.
        /// Repeat --script to run several. Requires --store.
        #[arg(long = "script", value_name = "PATH")]
        scripts: Vec<PathBuf>,
    },
    #[command(flatten)]
    Capture(CaptureCommand),
}

#[derive(Subcommand)]
enum CaptureCommand {
    /// Serve local web pages that show the recorded conversations.
    Browse {
        /// Loopback address of the pages.
        #[arg(long, value_name = "ADDR", default_value = UI_ADDR, value_parser = browser::ui_addr)]
        addr: SocketAddr,
    },
    /// Inspect recorded HTTP exchanges.
    #[command(subcommand)]
    Exchange(exchange::ExchangeCommand),
    #[command(subcommand)]
    Store(StoreCommand),
    #[command(subcommand)]
    Session(SessionCommand),
    #[command(subcommand)]
    Step(StepCommand),
    #[command(subcommand)]
    Section(SectionCommand),
    #[command(subcommand)]
    Turn(TurnCommand),
}

#[derive(Subcommand)]
enum StoreCommand {
    /// Check the indexed blobs against their recorded sizes and SHA-256 digests.
    Verify,
    /// Count the recorded data, responses and tokens.
    Stats {
        /// Count only the responses that ended on this UTC day, and their tokens.
        #[arg(long, value_name = "YYYY-MM-DD")]
        day: Option<String>,
    },
}

#[derive(Subcommand)]
enum SessionCommand {
    /// List recorded sessions, latest start first.
    List {
        /// Maximum number of sessions.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
    /// Count the turns, steps, responses and tokens of a session.
    Stats {
        #[arg(long, value_name = "ID")]
        session_id: String,
    },
}

#[derive(Subcommand)]
enum StepCommand {
    /// List references for the 20 most recent steps with content hashes.
    List,
    /// Write the verified bytes of a referenced step to stdout.
    Content { reference: String },
    /// Find steps whose content contains the exact text, newest first.
    Search {
        #[arg(value_parser = clap::builder::NonEmptyStringValueParser::new())]
        text: String,
        /// Search only the steps of this session.
        #[arg(long, value_name = "ID")]
        session_id: Option<String>,
        /// Maximum number of matching steps.
        #[arg(long, default_value_t = 20, value_parser = clap::value_parser!(i64).range(1..))]
        limit: i64,
    },
}

#[derive(Subcommand)]
enum SectionCommand {
    /// Write the verified bytes of a referenced section to stdout.
    Content { reference: String },
}

#[derive(Subcommand)]
enum TurnCommand {
    /// List recorded turns, newest first.
    List {
        /// List only the turns of this session.
        #[arg(long, value_name = "ID")]
        session_id: Option<String>,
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
    /// Show the steps of a turn with their content, responses and tokens.
    Show {
        #[arg(long, value_name = "ID")]
        turn_id: String,
        /// Print the content in full instead of one shortened line for each step.
        #[arg(long)]
        full: bool,
    },
    /// List the earlier steps recalled when a turn opened.
    Context {
        #[arg(long, value_name = "ID")]
        turn_id: String,
    },
    /// List sections attached to a turn's opening context.
    Sections {
        #[arg(long, value_name = "ID")]
        turn_id: String,
    },
    /// List all steps in a turn selected by ID or by a step reference.
    #[command(group(clap::ArgGroup::new("selector").required(true).args(["turn_id", "from_step"])))]
    Steps {
        #[arg(long, value_name = "REFERENCE")]
        from_step: Option<String>,
        #[arg(long, value_name = "ID")]
        turn_id: Option<String>,
    },
}

fn run_capture(store: PathBuf, command: CaptureCommand) -> anyhow::Result<ExitCode> {
    match command {
        CaptureCommand::Browse { addr } => browser::serve(&store, addr)?,
        CaptureCommand::Exchange(command) => exchange::run(&store, command)?,
        CaptureCommand::Store(StoreCommand::Verify) => {
            let report = threadline_store::verify(store)?;
            if report.problems.is_empty() {
                println!("Verified indexed blobs: {}", report.checked);
            } else {
                for problem in report.problems {
                    eprintln!("{problem}");
                }
                return Ok(ExitCode::FAILURE);
            }
        }
        CaptureCommand::Store(StoreCommand::Stats { day }) => {
            stats::store(&store, day.as_deref())?;
        }
        CaptureCommand::Session(SessionCommand::Stats { session_id }) => {
            stats::session(&store, &session_id)?;
        }
        CaptureCommand::Session(SessionCommand::List { limit }) => {
            let sessions = threadline_store::list_sessions(store, limit)?;
            let mut stdout = io::stdout().lock();
            for session in sessions {
                writeln!(
                    stdout,
                    "{}\t{}\t{}\t{}",
                    session.session_id,
                    session.started_ts_us,
                    session.last_request_ts_us,
                    session.turns
                )?;
            }
            stdout.flush()?;
        }
        CaptureCommand::Step(StepCommand::List) => {
            let references = threadline_store::list_step_references(store)?;
            let mut stdout = io::stdout().lock();
            for reference in references {
                writeln!(stdout, "{reference}")?;
            }
            stdout.flush()?;
        }
        CaptureCommand::Step(StepCommand::Content { reference }) => {
            let bytes = threadline_store::read_step_content(store, &reference)?;
            write_bytes(&bytes)?;
        }
        CaptureCommand::Step(StepCommand::Search {
            text,
            session_id,
            limit,
        }) => {
            let matches =
                threadline_store::search_steps(store, &text, session_id.as_deref(), limit)?;
            let mut stdout = io::stdout().lock();
            for step in matches {
                writeln!(
                    stdout,
                    "{}\t{}\t{}\t{}",
                    step.content_reference,
                    step.turn_id.as_deref().unwrap_or("-"),
                    step.direction,
                    escape_controls(&step.excerpt)
                )?;
            }
            stdout.flush()?;
        }
        CaptureCommand::Section(SectionCommand::Content { reference }) => {
            let bytes = threadline_store::read_section_content(store, &reference)?;
            write_bytes(&bytes)?;
        }
        CaptureCommand::Turn(TurnCommand::List {
            session_id,
            kind,
            status,
            limit,
        }) => {
            let turns = threadline_store::list_turns(
                store,
                session_id.as_deref(),
                kind.as_deref(),
                status.as_deref(),
                limit,
            )?;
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
        CaptureCommand::Turn(TurnCommand::Show { turn_id, full }) => {
            turn::show(&store, &turn_id, full)?;
        }
        CaptureCommand::Turn(TurnCommand::Context { turn_id }) => {
            let context = threadline_store::turn_context_by_id(store, &turn_id)?;
            let mut stdout = io::stdout().lock();
            for entry in context.entries {
                writeln!(
                    stdout,
                    "{}\t{}\t{}\t{}",
                    entry.position, entry.kind, entry.content_reference, entry.provenance
                )?;
            }
            stdout.flush()?;
        }
        CaptureCommand::Turn(TurnCommand::Sections { turn_id }) => {
            let opening = threadline_store::turn_sections_by_id(store, &turn_id)?;
            let mut stdout = io::stdout().lock();
            for section in opening.sections {
                writeln!(
                    stdout,
                    "{}\t{}\t{}",
                    section.position,
                    section.kind,
                    section.content_reference.as_deref().unwrap_or("-")
                )?;
            }
            stdout.flush()?;
        }
        CaptureCommand::Turn(TurnCommand::Steps { turn_id, from_step }) => {
            let turn = match (turn_id, from_step) {
                (Some(id), None) => threadline_store::turn_steps_by_id(store, &id)?,
                (None, Some(reference)) => {
                    threadline_store::turn_steps_from_step(store, &reference)?
                }
                _ => unreachable!("clap requires exactly one turn selector"),
            };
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

fn escape_controls(text: &str) -> String {
    let mut escaped = String::with_capacity(text.len());
    for character in text.chars() {
        if character.is_control() {
            escaped.extend(character.escape_default());
        } else {
            escaped.push(character);
        }
    }
    escaped
}

fn write_bytes(bytes: &[u8]) -> io::Result<()> {
    let mut stdout = io::stdout().lock();
    stdout.write_all(bytes)?;
    stdout.flush()
}

fn usage_error(kind: ErrorKind, message: impl std::fmt::Display) -> ! {
    Cli::command().error(kind, message).exit()
}

fn run(cli: Cli) -> anyhow::Result<ExitCode> {
    match (cli.command, cli.store) {
        (Command::Proxy { raw: true, .. }, None) => usage_error(
            ErrorKind::MissingRequiredArgument,
            "--raw requires --store <DIR>",
        ),
        (
            Command::Proxy {
                inline_thinking: Some(_),
                ..
            },
            None,
        ) => usage_error(
            ErrorKind::MissingRequiredArgument,
            "--inline-thinking requires --store <DIR>",
        ),
        (Command::Proxy { ui: Some(_), .. }, None) => usage_error(
            ErrorKind::MissingRequiredArgument,
            "--ui requires --store <DIR>",
        ),
        (Command::Proxy { scripts, .. }, None) if !scripts.is_empty() => usage_error(
            ErrorKind::MissingRequiredArgument,
            "--script requires --store <DIR>",
        ),
        (
            Command::Proxy {
                routes,
                raw,
                inline_thinking,
                ui,
                scripts,
            },
            store,
        ) => {
            let routes = proxy::routes(&routes)
                .unwrap_or_else(|err| usage_error(ErrorKind::ValueValidation, format!("{err:#}")));
            let scripts = script::read(&scripts)?;
            proxy::run(
                routes,
                store,
                raw,
                inline_thinking.unwrap_or_default(),
                ui,
                scripts,
            )?;
            Ok(ExitCode::SUCCESS)
        }
        (Command::Capture(command), Some(store)) => run_capture(store, command),
        (Command::Capture(_), None) => usage_error(
            ErrorKind::MissingRequiredArgument,
            "capture commands require --store <DIR>",
        ),
    }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ui_takes_an_optional_address() {
        let route = "--route=127.0.0.1:0=http://localhost:1";
        for (args, expected) in [
            (&["--ui", route][..], Some("127.0.0.1:8788")),
            (&[route, "--ui"], Some("127.0.0.1:8788")),
            (&["--ui=127.0.0.1:8799", route], Some("127.0.0.1:8799")),
            (&["--ui", "127.0.0.1:8799", route], Some("127.0.0.1:8799")),
            (&[route], None),
        ] {
            let cli = Cli::try_parse_from([&["threadline", "proxy"], args].concat()).unwrap();
            let Command::Proxy { ui, .. } = cli.command else {
                panic!("not the proxy");
            };
            assert_eq!(ui, expected.map(|address| address.parse().unwrap()));
        }
    }
}
