use std::io;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use micro_redis::frame::Frame;
use tokio::net::{TcpListener, TcpStream};

use crate::client::Client;
use crate::conn::{into_args, Conn};
use crate::migrate;
use crate::proto::{NodeStatus, RingInfo, StatusInfo};
use crate::ring::Ring;

pub struct Config {
    pub nodes: Vec<String>,
    pub vnodes: usize,
}

#[derive(Clone)]
pub struct Current {
    pub epoch: u64,
    pub vnodes: usize,
    pub nodes: Vec<String>,
    pub progress: String,
}

pub struct State {
    cur: Mutex<Current>,
    pub(crate) change: tokio::sync::Mutex<()>,
}

impl State {
    pub fn snapshot(&self) -> Current {
        self.cur.lock().unwrap().clone()
    }

    pub fn set_progress(&self, text: impl Into<String>) {
        self.cur.lock().unwrap().progress = text.into();
    }

    pub fn publish(&self, epoch: u64, nodes: Vec<String>) {
        let mut cur = self.cur.lock().unwrap();
        cur.epoch = epoch;
        cur.nodes = nodes;
        cur.progress = "none".into();
    }
}

pub async fn serve(listener: TcpListener, config: Config) -> io::Result<()> {
    let ring = Ring::new(&config.nodes, config.vnodes)
        .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e))?;
    let current = Current {
        epoch: 1,
        vnodes: ring.vnodes(),
        nodes: ring.nodes().to_vec(),
        progress: "none".into(),
    };
    let state = Arc::new(State {
        cur: Mutex::new(current.clone()),
        change: tokio::sync::Mutex::new(()),
    });

    tokio::spawn(async move {
        for node in current.nodes.clone() {
            let current = current.clone();
            tokio::spawn(async move {
                for _ in 0..40 {
                    if migrate::install(&node, current.epoch, current.vnodes, &current.nodes)
                        .await
                        .is_ok()
                    {
                        return;
                    }
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            });
        }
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

fn arity_err(name: &str) -> Frame {
    Frame::Error(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

async fn execute(args: &[Vec<u8>], state: &State) -> Frame {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    match (name.as_str(), args.len()) {
        ("PING", 1) => Frame::simple("PONG"),
        ("RING", 1) => {
            let cur = state.snapshot();
            RingInfo { epoch: cur.epoch, vnodes: cur.vnodes, nodes: cur.nodes }.to_frame()
        }
        ("STATUS", 1) => status(state).await.to_frame(),
        ("ADDNODE" | "REMOVENODE", 2) => {
            let addr = String::from_utf8_lossy(&args[1]).to_string();
            let result = if name == "ADDNODE" {
                migrate::add_node(state, &addr).await
            } else {
                migrate::remove_node(state, &addr).await
            };
            match result {
                Ok(msg) => Frame::Simple(format!("OK {msg}")),
                Err(e) => Frame::Error(format!("ERR {e}")),
            }
        }
        ("PING" | "RING" | "STATUS" | "ADDNODE" | "REMOVENODE", _) => arity_err(&name),
        _ => Frame::Error(format!(
            "ERR unknown command '{}'",
            name.to_ascii_lowercase()
        )),
    }
}


async fn status(state: &State) -> StatusInfo {
    let cur = state.snapshot();
    let handles: Vec<_> = cur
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
    StatusInfo { epoch: cur.epoch, vnodes: cur.vnodes, progress: cur.progress, nodes }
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