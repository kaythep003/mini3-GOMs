use std::process::ExitCode;

use clap::{Parser, Subcommand};
use cluster::client::Client;
use cluster::proto::{format_status, StatusInfo};

#[derive(Parser, Debug)]
#[command(name = "cluster-ctl", about = "Control a Micro-Redis cluster")]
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
        Cmd::AddNode { addr } => Err(format!(
            "add-node {addr}: not implemented yet (the cluster is static)"
        )),
        Cmd::RemoveNode { addr } => Err(format!(
            "remove-node {addr}: not implemented yet (the cluster is static)"
        )),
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
