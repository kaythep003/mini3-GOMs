use std::io;
use std::sync::Arc;
use std::time::Duration;

use micro_redis::frame::Frame;
use tokio::net::{TcpListener, TcpStream};

use crate::client::Client;
use crate::conn::{into_args, Conn};
use crate::proto::{NodeStatus, RingInfo, StatusInfo};
use crate::ring::Ring;

pub struct Config {
    pub nodes: Vec<String>,
    pub vnodes: usize,
}

struct State {
    epoch: u64,
    vnodes: usize,
    nodes: Vec<String>,
}

pub async fn serve(listener: TcpListener, config: Config) -> io::Result<()> {
    let ring = Ring::new(&config.nodes, config.vnodes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let state = Arc::new(State {
        epoch: 1,
        vnodes: ring.vnodes(),
        nodes: ring.nodes().to_vec(),
    });
    loop {
        let (stream, _) = match listener.accept().await {
            Ok(x) => x,
            Err(e) => {
                eprintln!("accept error: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let state = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(e) = handle(stream, state).await {
                eprintln!("coordinator connection error: {e}");
            }
        });
    }
}

async fn handle(stream: TcpStream, state: Arc<State>) -> io::Result<()> {
    let mut conn = Conn::new(stream);
    while let Some(request) = conn.next().await? {
        let reply = match into_args(request) {
            Ok(args) => execute(&args, &state).await,
            Err(e) => e,
        };
        conn.reply(&reply);
    }
    Ok(())
}

async fn execute(args: &[Vec<u8>], state: &State) -> Frame {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    match name.as_str() {
        "PING" if args.len() == 1 => Frame::simple("PONG"),
        "RING" if args.len() == 1 => RingInfo {
            epoch: state.epoch,
            vnodes: state.vnodes,
            nodes: state.nodes.clone(),
        }
            .to_frame(),
        "STATUS" if args.len() == 1 => status(state).await.to_frame(),
        "PING" | "RING" | "STATUS" => Frame::Error(format!(
            "ERR wrong number of arguments for '{}' command",
            name.to_ascii_lowercase()
        )),
        _ => Frame::Error(format!(
            "ERR unknown command '{}'",
            name.to_ascii_lowercase()
        )),
    }
}


async fn status(state: &State) -> StatusInfo {
    let handles: Vec<_> = state
        .nodes
        .iter()
        .map(|addr| {
            let addr = addr.clone();
            let task = tokio::spawn({
                let addr = addr.clone();
                async move { count_keys(&addr).await }
            });
            (addr, task)
        })
        .collect();

    let mut nodes = Vec::with_capacity(handles.len());
    for (addr, task) in handles {
        let keys = task.await.ok().flatten();
        nodes.push(NodeStatus { addr, keys });
    }
    StatusInfo {
        epoch: state.epoch,
        vnodes: state.vnodes,
        progress: "none (static cluster)".into(),
        nodes,
    }
}

async fn count_keys(addr: &str) -> Option<u64> {
    tokio::time::timeout(Duration::from_secs(2), async {
        let mut client = Client::connect(addr).await.ok()?;
        match client.call(&["DBSIZE"]).await.ok()? {
            Frame::Integer(n) if n >= 0 => Some(n as u64),
            _ => None,
        }
    })
        .await
        .ok()
        .flatten()
}
