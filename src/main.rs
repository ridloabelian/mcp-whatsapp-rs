use anyhow::Result;
use clap::{Parser, Subcommand};
use mcp_whatsapp_rs::collector::{CollectorExit, CollectorMode, run_collector};
use mcp_whatsapp_rs::config::{AppConfig, EXIT_CODE_UNPAIRED};
use mcp_whatsapp_rs::db::{ArchiveReader, SyncStatus};
use mcp_whatsapp_rs::fencing::FencedResponse;
use mcp_whatsapp_rs::mcp::WhatsappReadOnlyMcp;
use rmcp::{ServiceExt, transport::stdio};
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

#[derive(Debug, Parser)]
#[command(
    name = "mcp-whatsapp-rs",
    version,
    about = "Read-only silent-reader WhatsApp collector daemon and MCP server in Rust"
)]
struct Cli {
    /// Override private data directory (default: $XDG_DATA_HOME/mcp-whatsapp-rs or ~/.local/share/mcp-whatsapp-rs)
    #[arg(long, global = true, env = "MCP_WHATSAPP_DATA_DIR")]
    data_dir: Option<PathBuf>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Debug, Subcommand)]
enum Commands {
    /// Pair a WhatsApp account interactively via QR code or phone pair code, then run initial sync
    Pair {
        /// Optional phone number in international format without '+' (e.g. 6281234567890) for 8-char pair code
        #[arg(long, short = 'p')]
        phone: Option<String>,
        /// Optional custom 8-char pair code (requires --phone)
        #[arg(long, short = 'c')]
        code: Option<String>,
        /// Also archive WhatsApp Status broadcasts (disabled by default)
        #[arg(long)]
        include_status: bool,
        /// Also archive WhatsApp Newsletters/Channels (disabled by default)
        #[arg(long)]
        include_newsletters: bool,
    },
    /// Run 24/7 silent-reader collector daemon (never sends messages, read receipts, or online presence)
    Daemon {
        /// Also archive WhatsApp Status broadcasts (disabled by default)
        #[arg(long)]
        include_status: bool,
        /// Also archive WhatsApp Newsletters/Channels (disabled by default)
        #[arg(long)]
        include_newsletters: bool,
    },
    /// Start strictly read-only MCP server over stdio (reads SQLite WAL archive only; never touches network)
    Mcp,
    /// Print local archive sync status as JSON
    Status,
    /// Print a quick fenced JSON recap of recent WhatsApp messages in the terminal
    Recap {
        /// Lookback hours (default 24)
        #[arg(long, default_value_t = 24)]
        hours: i64,
        /// Only show unreplied chats
        #[arg(long)]
        only_unreplied: bool,
    },
}

fn init_logging(is_mcp: bool) {
    let default_level = if is_mcp { "warn" } else { "info" };
    let filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(default_level));

    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .with_ansi(!is_mcp)
        .init();
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let is_mcp = matches!(cli.command, Commands::Mcp);
    init_logging(is_mcp);

    match cli.command {
        Commands::Pair {
            phone,
            code,
            include_status,
            include_newsletters,
        } => {
            let cfg =
                AppConfig::load(cli.data_dir.as_deref(), include_status, include_newsletters)?;
            let normalized_phone = phone.map(|p| {
                p.trim()
                    .trim_start_matches('+')
                    .chars()
                    .filter(|c| c.is_ascii_digit())
                    .collect::<String>()
            });
            let _ = run_collector(
                cfg,
                CollectorMode::Pair {
                    phone: normalized_phone,
                    custom_code: code,
                },
            )
            .await?;
        }
        Commands::Daemon {
            include_status,
            include_newsletters,
        } => {
            let cfg =
                AppConfig::load(cli.data_dir.as_deref(), include_status, include_newsletters)?;
            let exit = run_collector(cfg, CollectorMode::Daemon).await?;
            if exit == CollectorExit::Unpaired {
                std::process::exit(EXIT_CODE_UNPAIRED);
            }
        }
        Commands::Mcp => {
            let cfg = AppConfig::load(cli.data_dir.as_deref(), false, false)?;
            let service = WhatsappReadOnlyMcp::new(cfg).serve(stdio()).await?;
            service.waiting().await?;
        }
        Commands::Status => {
            let cfg = AppConfig::load(cli.data_dir.as_deref(), false, false)?;
            let archive_path = cfg.archive_db_path();
            let status = if archive_path.exists() {
                ArchiveReader::open_readonly(&archive_path)?.get_sync_status()?
            } else {
                SyncStatus::empty_uninitialized()
            };
            println!("{}", serde_json::to_string_pretty(&status)?);
        }
        Commands::Recap {
            hours,
            only_unreplied,
        } => {
            let cfg = AppConfig::load(cli.data_dir.as_deref(), false, false)?;
            let archive_path = cfg.archive_db_path();
            if !archive_path.exists() {
                anyhow::bail!(
                    "Archive DB does not exist yet at {}. Run 'mcp-whatsapp-rs pair' first.",
                    archive_path.display()
                );
            }
            let now = chrono::Utc::now().timestamp();
            let since_ts = now - hours.clamp(1, 2160) * 3600;
            let reader = ArchiveReader::open_readonly(&archive_path)?;
            let recap =
                reader.daily_recap(&cfg.chat_filter, since_ts, now, only_unreplied, 25, 8)?;
            println!(
                "{}",
                serde_json::to_string_pretty(&FencedResponse::new(recap, false))?
            );
        }
    }

    Ok(())
}
