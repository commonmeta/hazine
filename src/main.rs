use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand, ValueEnum};
use tracing_subscriber::EnvFilter;

use hazine::{Config, supervisor, token};

/// Run a DuckDB Quack server for DuckLake on localhost.
///
/// Settings come from flags, then HAZINE_* environment variables, then
/// defaults. Quack listens on a loopback address only: connect through an SSH
/// tunnel (ssh -N -L 1294:127.0.0.1:1294 <host>).
#[derive(Parser)]
#[command(version, about)]
struct Cli {
    /// Log format.
    #[arg(
        long,
        env = "HAZINE_LOG_FORMAT",
        value_enum,
        default_value_t,
        global = true
    )]
    log_format: LogFormat,

    #[command(subcommand)]
    command: Command,
}

#[derive(Clone, Copy, Default, ValueEnum)]
enum LogFormat {
    #[default]
    Text,
    Json,
}

#[derive(Subcommand)]
enum Command {
    /// Start DuckDB with the init file and keep it serving Quack.
    Serve(ServeArgs),
    /// Print a new random access token, for QUACK_TOKEN.
    Token {
        /// Characters in the token.
        #[arg(long, default_value_t = 40)]
        length: usize,
    },
}

#[derive(Args)]
struct ServeArgs {
    /// The DuckDB CLI (≥ 2.0, with the quack extension installed): a path,
    /// or a name looked up in PATH.
    #[arg(long, env = "HAZINE_DUCKDB", default_value = "duckdb")]
    duckdb: PathBuf,

    /// SQL run at start: settings, extensions, the DuckLake attach and
    /// quack_serve, which should listen on getenv('HAZINE_QUACK_ADDR').
    #[arg(long, env = "HAZINE_INIT", default_value = "/etc/hazine/init.sql")]
    init: PathBuf,

    /// A DuckDB database file to open; in memory without one.
    #[arg(long, env = "HAZINE_DATABASE")]
    database: Option<PathBuf>,

    /// Where Quack listens; handed to the init file as HAZINE_QUACK_ADDR.
    /// Must be a loopback address.
    #[arg(long, env = "HAZINE_QUACK_ADDR", default_value = "127.0.0.1:1294")]
    quack_addr: SocketAddr,

    /// Seconds DuckDB may take to start listening before hazine warns.
    #[arg(long, env = "HAZINE_READY_TIMEOUT", default_value_t = 60)]
    ready_timeout: u64,

    /// Seconds DuckDB has to exit on shutdown before it is killed.
    #[arg(long, env = "HAZINE_STOP_TIMEOUT", default_value_t = 30)]
    stop_timeout: u64,

    /// Exits in a row before Quack was listening after which hazine gives up
    /// (and exits non-zero, for the service manager to see).
    #[arg(long, env = "HAZINE_MAX_FAILURES", default_value_t = 5)]
    max_failures: u32,
}

impl From<ServeArgs> for Config {
    fn from(args: ServeArgs) -> Self {
        Config {
            duckdb: args.duckdb,
            init: args.init,
            database: args.database,
            quack_addr: args.quack_addr,
            ready_timeout: Duration::from_secs(args.ready_timeout),
            stop_timeout: Duration::from_secs(args.stop_timeout),
            restart_delay: Duration::from_secs(1),
            max_failures: args.max_failures.max(1),
        }
    }
}

fn init_logging(format: LogFormat) {
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    let builder = tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr);
    match format {
        LogFormat::Text => builder.init(),
        LogFormat::Json => builder.json().init(),
    }
}

/// Complete on SIGTERM or Ctrl-C.
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        match signal(SignalKind::terminate()) {
            Ok(mut term) => {
                tokio::select! {
                    _ = term.recv() => {}
                    _ = tokio::signal::ctrl_c() => {}
                }
            }
            Err(error) => {
                tracing::warn!(%error, "cannot listen for SIGTERM; only Ctrl-C stops hazine");
                let _ = tokio::signal::ctrl_c().await;
            }
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
    tracing::info!("shutting down");
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    init_logging(cli.log_format);
    match cli.command {
        Command::Serve(args) => match supervisor::run(args.into(), shutdown_signal()).await {
            Ok(()) => ExitCode::SUCCESS,
            Err(error) => {
                tracing::error!(%error, "hazine failed");
                ExitCode::FAILURE
            }
        },
        Command::Token { length } => match token::generate(length) {
            Ok(token) => {
                println!("{token}");
                ExitCode::SUCCESS
            }
            Err(error) => {
                eprintln!("error: generating a token: {error}");
                ExitCode::FAILURE
            }
        },
    }
}
