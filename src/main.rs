//! hbwatch — folder-watching HandBrake auto-transcode daemon.

mod config;
mod control;
mod encoder;
mod mover;
mod notify_ntfy;
mod preset;
mod progress;
mod queue;
mod runtime;
mod scan;
mod server;
mod service;
mod status;
mod statuscmd;
mod watcher;

use std::io::IsTerminal;
use std::path::PathBuf;

use anyhow::Result;
use clap::{Parser, Subcommand};
use tracing_subscriber::EnvFilter;

use config::ResolvedConfig;

#[derive(Parser)]
#[command(
    name = "hbwatch",
    version,
    about = "Folder-watching HandBrake auto-transcoder"
)]
struct Cli {
    /// Path to the config file (accepted before or after the subcommand)
    #[arg(long, short, global = true)]
    config: Option<PathBuf>,
    #[command(subcommand)]
    command: Option<Command>,
}

#[derive(Subcommand)]
enum Command {
    /// Start the watcher daemon (default)
    Run,
    /// Validate config, print the resolved plan, and exit
    Check,
    /// Print what the running daemon is doing (or the queue file if offline)
    Status,
    /// Install the background service (launchd on macOS, systemd on Linux)
    Install,
    /// Remove the background service
    Uninstall,
}

#[tokio::main]
async fn main() -> Result<()> {
    let cli = Cli::parse();
    let config_path = cli.config.unwrap_or_else(default_config_path);
    let raw = config::load(&config_path)?;
    init_tracing(&raw.settings.log_level);
    let resolved = config::resolve(raw)?;
    dispatch(cli.command, resolved, &config_path).await
}

async fn dispatch(
    command: Option<Command>,
    cfg: ResolvedConfig,
    config_path: &std::path::Path,
) -> Result<()> {
    match command.unwrap_or(Command::Run) {
        Command::Run => runtime::run(cfg, config_path.to_path_buf()).await,
        Command::Check => {
            print_plan(&cfg);
            Ok(())
        }
        Command::Status => statuscmd::run(&cfg).await,
        Command::Install => service::install(config_path),
        Command::Uninstall => service::uninstall(),
    }
}

fn print_plan(cfg: &ResolvedConfig) {
    println!("hbwatch configuration ({} folder(s)):\n", cfg.folders.len());
    println!("  watch_mode: {:?}", cfg.settings.watch_mode);
    println!("  handbrake:  {}", cfg.settings.handbrake_cli);
    println!("  state_file: {}\n", cfg.state_file.display());
    for folder in &cfg.folders {
        println!("  [{}]", folder.name);
        println!("    watch:     {}", folder.watch_dir.display());
        println!(
            "    preset:    {} (-Z \"{}\")",
            folder.preset_file.display(),
            folder.preset_name
        );
        let layout = match folder.title_subdir {
            true => "<title>/<title>",
            false => "*",
        };
        println!(
            "    output:    {}/{layout}.{}",
            folder.output_dir.display(),
            folder.output_extension
        );
        println!("    originals: {}\n", folder.originals_dir.display());
    }
    let n = &cfg.notifications;
    println!(
        "  notifications: enabled={} failure={} item={} drain={}",
        n.enabled, n.on_failure, n.on_item_complete, n.on_queue_drain
    );
    let s = &cfg.server;
    match s.enabled {
        true => println!(
            "  status server:  http://{}:{}  (token: {})",
            s.bind,
            s.port,
            if s.token.is_some() { "set" } else { "none" }
        ),
        false => println!("  status server:  disabled"),
    }
}

fn init_tracing(level: &str) {
    // On a TTY the indicatif bars own the screen, so keep logs quiet and on
    // stderr to avoid fighting the bars; under a service, log normally.
    let interactive = std::io::stdout().is_terminal();
    let chosen = match interactive {
        true => "warn",
        false => level,
    };
    let filter = EnvFilter::try_new(chosen).unwrap_or_else(|_| EnvFilter::new("info"));
    tracing_subscriber::fmt()
        .with_env_filter(filter)
        .with_writer(std::io::stderr)
        .init();
}

fn default_config_path() -> PathBuf {
    let home = std::env::var_os("HOME")
        .map(PathBuf::from)
        .unwrap_or_default();
    home.join(".config/hbwatch/config.toml")
}
