use std::collections::{BTreeMap, HashMap};
use std::io;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use micro_redis::frame::Frame;
use tokio::net::{TcpListener, TcpStream};

use crate::client::Client;
use crate::conn::{into_args, Conn};
use crate::proto::RingInfo;
use crate::ring::Ring;

pub struct RingView {
    pub epoch: u64,
    pub ring: Ring,
}

pub struct RouterState {
    coordinator: String,
    view: RwLock<Arc<RingView>>,
}

impl RouterState {
    pub async fn connect(coordinator: String) -> io::Result<Arc<RouterState>> {
        let mut last_err = None;
        for _ in 0..50 {
            match fetch_view(&coordinator).await {
                Ok(view) => {
                    return Ok(Arc::new(RouterState {
                        coordinator,
                        view: RwLock::new(Arc::new(view)),
                    }))
                }
                Err(e) => {
                    last_err = Some(e);
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        }
        Err(last_err.unwrap())
    }

    pub fn view(&self) -> Arc<RingView> {
        self.view.read().unwrap().clone()
    }

    pub async fn refresh(&self) -> io::Result<()> {
        let fresh = fetch_view(&self.coordinator).await?;
        let mut current = self.view.write().unwrap();
        if fresh.epoch > current.epoch {
            *current = Arc::new(fresh);
        }
        Ok(())
    }
}

impl RouterState {
    async fn catch_up(&self, seen: u64) {
        let _ = self.refresh().await;
        if self.view().epoch <= seen {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }
}


const RETRY_WINDOW: Duration = Duration::from_secs(20);

fn invalid(msg: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg)
}

async fn fetch_view(coordinator: &str) -> io::Result<RingView> {
    let mut client = Client::connect(coordinator).await?;
    let reply = client.call(&["RING"]).await?;
    let info = RingInfo::from_frame(reply).map_err(invalid)?;
    let ring = info.build_ring().map_err(invalid)?;
    Ok(RingView { epoch: info.epoch, ring })
}

pub async fn serve(listener: TcpListener, coordinator: String) -> io::Result<()> {
    let state = RouterState::connect(coordinator).await?;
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
            if let Err(e) = handle_client(stream, state).await {
                if !matches!(
                    e.kind(),
                    io::ErrorKind::ConnectionReset | io::ErrorKind::BrokenPipe
                ) {
                    eprintln!("client connection error: {e}");
                }
            }
        });
    }
}

async fn handle_client(stream: TcpStream, state: Arc<RouterState>) -> io::Result<()> {
    let mut conn = Conn::new(stream);
    let mut nodes = NodeConns::default();
    while let Some(request) = conn.next().await? {
        let reply = route(request, &state, &mut nodes).await;
        conn.reply(&reply);
    }
    Ok(())
}

#[derive(Default)]
struct NodeConns {
    conns: HashMap<String, Client>,
}

impl NodeConns {
    async fn call(&mut self, addr: &str, args: &[Vec<u8>]) -> io::Result<Frame> {
        if !self.conns.contains_key(addr) {
            let client = Client::connect(addr).await?;
            self.conns.insert(addr.to_string(), client);
        }
        let client = self.conns.get_mut(addr).unwrap();
        match client.call(args).await {
            Ok(reply) => Ok(reply),
            Err(e) => {
                self.conns.remove(addr);
                Err(e)
            }
        }
    }
}

fn arity_err(name: &str) -> Frame {
    Frame::Error(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

enum Sent {
    Reply(Frame),
    Retry,
}

async fn send(state: &RouterState, nodes: &mut NodeConns, addr: &str, args: &[Vec<u8>], seen: u64) -> Sent {
    match nodes.call(addr, args).await {
        Ok(Frame::Error(e)) if e.starts_with("MOVED") => {
            state.catch_up(seen).await;
            Sent::Retry
        }
        Ok(Frame::Error(e)) if e.starts_with("TRYAGAIN") => {
            tokio::time::sleep(Duration::from_millis(10)).await;
            Sent::Retry
        }
        Ok(reply) => Sent::Reply(reply),
        Err(e) => {

            let _ = state.refresh().await;
            if state.view().ring.nodes().iter().any(|n| n == addr) {
                Sent::Reply(Frame::Error(format!("ERR node {addr} unreachable: {e}")))
            } else {
                Sent::Retry
            }
        }
    }
}

fn busy() -> Frame {
    Frame::error("ERR the cluster is changing and this request waited too long, try again")
}


async fn keyed(state: &RouterState, nodes: &mut NodeConns, args: &[Vec<u8>]) -> Frame {
    let deadline = Instant::now() + RETRY_WINDOW;
    loop {
        let view = state.view();
        let addr = view.ring.owner(&args[1]).to_string();
        if let Sent::Reply(reply) = send(state, nodes, &addr, args, view.epoch).await {
            return reply;
        }
        if Instant::now() > deadline {
            return busy();
        }
    }
}


async fn exists(state: &RouterState, nodes: &mut NodeConns, args: &[Vec<u8>]) -> Frame {
    let deadline = Instant::now() + RETRY_WINDOW;
    'again: loop {
        let view = state.view();
        let mut by_owner: BTreeMap<String, Vec<Vec<u8>>> = BTreeMap::new();
        for key in &args[1..] {
            by_owner
                .entry(view.ring.owner(key).to_string())
                .or_default()
                .push(key.clone());
        }
        let mut total = 0;
        for (addr, keys) in by_owner {
            let mut request = vec![b"EXISTS".to_vec()];
            request.extend(keys);
            match send(state, nodes, &addr, &request, view.epoch).await {
                Sent::Reply(Frame::Integer(n)) => total += n,
                Sent::Reply(other) => return other,
                Sent::Retry => {
                    if Instant::now() > deadline {
                        return busy();
                    }
                    continue 'again;
                }
            }
        }
        return Frame::Integer(total);
    }
}

async fn route(request: Frame, state: &RouterState, nodes: &mut NodeConns) -> Frame {
    let args = match into_args(request) {
        Ok(args) => args,
        Err(e) => return e,
    };
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    match name.as_str() {
        // Answered by the router itself.
        "PING" => match args.len() {
            1 => Frame::simple("PONG"),
            2 => Frame::Bulk(args[1].clone()),
            _ => arity_err(&name),
        },
        // As in Redis Cluster, only database 0 exists.
        "SELECT" => {
            if args.len() != 2 {
                return arity_err(&name);
            }
            match std::str::from_utf8(&args[1]).ok().and_then(|s| s.parse::<i64>().ok()) {
                None => Frame::error("ERR value is not an integer or out of range"),
                Some(0) => Frame::simple("OK"),
                Some(_) => Frame::error("ERR DB index is out of range"),
            }
        }

        "GET" | "SET" | "LPUSH" | "RPUSH" | "LRANGE" | "LLEN" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            keyed(state, nodes, &args).await
        }

        "EXISTS" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            exists(state, nodes, &args).await
        }
        _ => Frame::Error(format!(
            "ERR unknown command '{}'",
            name.to_ascii_lowercase()
        )),
    }
}