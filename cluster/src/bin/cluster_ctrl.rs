use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cluster::client::Client;
use cluster::proto::{format_status, StatusInfo};
use micro_redis::frame::Frame;

#[derive(Parser, Debug)]
#[command(name = "cluster_ctrl")]
struct Cli {
    #[arg(long, global = true, default_value = "127.0.0.1:7000")]
    coordinator: String,

    #[command(subcommand)]
    command: Cmd,
}

#[derive(Subcommand, Debug)]
enum Cmd {
    Status,
    AddNode { addr: String },

    RemoveNode { addr: String },
}
async fn change(coordinator: &str, command: &str, addr: &str) -> Result<(), String> {
    let mut client = Client::connect(coordinator)
        .await
        .map_err(|e| format!("cannot reach the coordinator at {coordinator}: {e}"))?;
    match client.call(&[command, addr]).await.map_err(|e| format!("{command} failed: {e}"))? {
        Frame::Simple(msg) => {
            println!("{msg}");
            Ok(())
        }
        Frame::Error(e) => Err(e),
        other => Err(format!("unexpected reply: {other:?}")),
    }
}

async fn run(cli: Cli) -> Result<(), String> {
    match cli.command {
        Cmd::Status => {
            let mut client = Client::connect(&cli.coordinator)
                .await
                .map_err(|e| format!("cannot reach the coordinator at {}: {e}", cli.coordinator))?;
            let reply = client
                .call(&["STATUS"])
                .await
                .map_err(|e| format!("STATUS failed: {e}"))?;
            let info = StatusInfo::from_frame(reply)?;
            print!("{}", format_status(&info));
            Ok(())
        }
        Cmd::AddNode { addr } => change(&cli.coordinator, "ADDNODE", &addr).await,
        Cmd::RemoveNode { addr } => change(&cli.coordinator, "REMOVENODE", &addr).await,
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    match run(Cli::parse()).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("error: {e}");
            ExitCode::FAILURE
        }
    }
}
