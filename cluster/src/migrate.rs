use std::collections::HashMap;
use std::time::{Duration, Instant};

use micro_redis::frame::Frame;

use crate::client::Client;
use crate::coordinator::State;
use crate::ring::Ring;

const CALL_TIMEOUT: Duration = Duration::from_secs(30);

/// One command to one node.
async fn call(addr: &str, args: &[Vec<u8>]) -> Result<Frame, String> {
    let run = async {
        let mut c = Client::connect(addr).await?;
        c.call(args).await
    };
    match tokio::time::timeout(CALL_TIMEOUT, run).await {
        Err(_) => Err(format!("{addr}: timed out")),
        Ok(Err(e)) => Err(format!("{addr}: {e}")),
        Ok(Ok(Frame::Error(e))) => Err(format!("{addr}: {e}")),
        Ok(Ok(reply)) => Ok(reply),
    }
}

fn cmd(parts: &[&str]) -> Vec<Vec<u8>> {
    parts.iter().map(|p| p.as_bytes().to_vec()).collect()
}

/// A set of open connections, so copying many keys does not reconnect each time.
#[derive(Default)]
struct Conns(HashMap<String, Client>);

impl Conns {
    /// Several commands at once; any error reply counts as a failure.
    async fn call_many(&mut self, addr: &str, commands: &[Vec<Vec<u8>>]) -> Result<(), String> {
        if !self.0.contains_key(addr) {
            let c = Client::connect(addr).await.map_err(|e| format!("{addr}: {e}"))?;
            self.0.insert(addr.to_string(), c);
        }
        let c = self.0.get_mut(addr).unwrap();
        let result = tokio::time::timeout(CALL_TIMEOUT, c.call_many(commands)).await;
        let replies = match result {
            Err(_) => {
                self.0.remove(addr);
                return Err(format!("{addr}: timed out"));
            }
            Ok(Err(e)) => {
                self.0.remove(addr);
                return Err(format!("{addr}: {e}"));
            }
            Ok(Ok(replies)) => replies,
        };
        match replies.into_iter().find_map(|r| if let Frame::Error(e) = r { Some(e) } else { None }) {
            Some(e) => Err(format!("{addr}: {e}")),
            None => Ok(()),
        }
    }
}

/// How many `XLOAD`s go out before waiting for the replies.
const BATCH: usize = 500;

/// Send `entries` to `dst` as pipelined `XLOAD`s, `BATCH` at a time.
async fn load_batched(conns: &mut Conns, dst: &str, entries: Vec<Entry>) -> Result<usize, String> {
    let n = entries.len();
    let mut batch: Vec<Vec<Vec<u8>>> = Vec::with_capacity(BATCH);
    for (key, kind, items) in entries {
        let mut args = vec![b"XLOAD".to_vec(), key, kind];
        args.extend(items);
        batch.push(args);
        if batch.len() == BATCH {
            conns.call_many(dst, &batch).await?;
            batch.clear();
        }
    }
    if !batch.is_empty() {
        conns.call_many(dst, &batch).await?;
    }
    Ok(n)
}

/// Give `addr` the ring for `epoch`.
pub async fn install(addr: &str, epoch: u64, vnodes: usize, nodes: &[String]) -> Result<(), String> {
    let (e, v) = (epoch.to_string(), vnodes.to_string());
    let mut args = cmd(&["XRING", &e, addr, &v]);
    args.extend(nodes.iter().map(|n| n.as_bytes().to_vec()));
    call(addr, &args).await.map(|_| ())
}

/// `install`, tried again for a few seconds: the flip must not be left half done.
async fn install_retry(addr: &str, epoch: u64, vnodes: usize, nodes: &[String]) -> Result<(), String> {
    let mut last = String::new();
    for _ in 0..20 {
        match install(addr, epoch, vnodes, nodes).await {
            Ok(()) => return Ok(()),
            Err(e) => last = e,
        }
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    Err(last)
}

async fn freeze(addr: &str, epoch: u64, vnodes: usize, next: &[String]) -> Result<(), String> {
    let (e, v) = (epoch.to_string(), vnodes.to_string());
    let mut args = cmd(&["XFREEZE", &e, &v]);
    args.extend(next.iter().map(|n| n.as_bytes().to_vec()));
    call(addr, &args).await.map(|_| ())
}

async fn unfreeze_all(nodes: &[String]) {
    for n in nodes {
        let _ = call(n, &cmd(&["XUNFREEZE"])).await;
    }
}

/// Take a copy of the frozen keys of `src`: (key, kind, values).
async fn dump(src: &str) -> Result<Vec<(Vec<u8>, Vec<u8>, Vec<Vec<u8>>)>, String> {
    let Frame::Array(entries) = call(src, &cmd(&["XDUMP"])).await? else {
        return Err(format!("{src}: unexpected XDUMP reply"));
    };
    let bad = || format!("{src}: malformed XDUMP entry");
    entries
        .into_iter()
        .map(|entry| {
            let Frame::Array(parts) = entry else { return Err(bad()) };
            let [Frame::Bulk(key), Frame::Bulk(kind), Frame::Array(items)] = <[Frame; 3]>::try_from(parts).map_err(|_| bad())? else {
                return Err(bad());
            };
            let items = items
                .into_iter()
                .map(|i| if let Frame::Bulk(b) = i { Ok(b) } else { Err(bad()) })
                .collect::<Result<Vec<_>, _>>()?;
            Ok((key, kind, items))
        })
        .collect()
}

type Entry = (Vec<u8>, Vec<u8>, Vec<Vec<u8>>);

/// Run the jobs at the same time and wait for every one to finish (even after one
/// fails, so nothing is still writing when the caller cleans up). Returns the sum
/// of the counts, or the first error.
async fn all<F>(jobs: Vec<F>) -> Result<usize, String>
where
    F: std::future::Future<Output = Result<usize, String>> + Send + 'static,
{
    let mut set = tokio::task::JoinSet::new();
    for job in jobs {
        set.spawn(job);
    }
    let (mut total, mut first_err) = (0, None);
    while let Some(done) = set.join_next().await {
        match done {
            Ok(Ok(n)) => total += n,
            Ok(Err(e)) => first_err = first_err.or(Some(e)),
            Err(e) => first_err = first_err.or(Some(format!("copy task failed: {e}"))),
        }
    }
    first_err.map_or(Ok(total), Err)
}

/// Copy the frozen keys of `src` to `dst`.
async fn copy_all(src: String, dst: String) -> Result<usize, String> {
    let entries = dump(&src).await?;
    load_batched(&mut Conns::default(), &dst, entries).await
}

/// Load `entries` into `dst`.
async fn load_all(dst: String, entries: Vec<Entry>) -> Result<usize, String> {
    load_batched(&mut Conns::default(), &dst, entries).await
}

fn sorted_with(nodes: &[String], extra: &str) -> Vec<String> {
    let mut next: Vec<String> = nodes.to_vec();
    next.push(extra.to_string());
    next.sort();
    next
}

pub async fn add_node(state: &State, new: &str) -> Result<String, String> {
    let _one_change_at_a_time = state.change.lock().await;
    let cur = state.snapshot();
    let (epoch, vnodes, nodes) = (cur.epoch, cur.vnodes, cur.nodes);
    if nodes.iter().any(|n| n == new) {
        return Err(format!("{new} is already in the cluster"));
    }
    let next = sorted_with(&nodes, new);
    Ring::new(&next, vnodes)?;
    let next_epoch = epoch + 1;

    // 1. The new node must be there and empty.
    state.set_progress(format!("adding {new}: checking it"));
    match call(new, &cmd(&["DBSIZE"])).await.map_err(|e| format!("cannot use {new}: {e}"))? {
        Frame::Integer(0) => {}
        Frame::Integer(n) => return Err(format!("{new} is not empty ({n} keys)")),
        other => return Err(format!("{new}: unexpected DBSIZE reply {other:?}")),
    }

    let result = add_node_inner(state, new, epoch, vnodes, &nodes, &next, next_epoch).await;
    if result.is_err() {
        state.set_progress("none");
    }
    result
}

async fn add_node_inner(
    state: &State,
    new: &str,
    epoch: u64,
    vnodes: usize,
    nodes: &[String],
    next: &[String],
    next_epoch: u64,
) -> Result<String, String> {
    let t0 = Instant::now();
    // 2. Make the current owners enforce the current ring.
    state.set_progress(format!("adding {new}: fencing the current nodes"));
    for n in nodes {
        install(n, epoch, vnodes, nodes).await?;
    }
    let fenced = t0.elapsed();

    // 3 + 4. Freeze, then copy. Any failure up to here can be undone.
    let t_freeze = Instant::now();
    let copied = async {
        state.set_progress(format!("adding {new}: freezing moving keys"));
        for n in nodes {
            freeze(n, next_epoch, vnodes, next).await?;
        }
        // Every old node sends its own share at the same time, so the pause is
        // about the slowest share, not the sum of them.
        state.set_progress(format!("adding {new}: copying from {} nodes in parallel", nodes.len()));
        all(nodes.iter().map(|src| copy_all(src.clone(), new.to_string())).collect()).await
    }
        .await;
    let moved = match copied {
        Ok(m) => m,
        Err(e) => {
            unfreeze_all(nodes).await;
            let _ = call(new, &cmd(&["XFLUSH"])).await;
            return Err(format!("add-node aborted, nothing changed: {e}"));
        }
    };

    let copy_done = t_freeze.elapsed();
    // 5. Flip: the receiver first, then the nodes that give keys up.
    state.set_progress(format!("adding {new}: switching to epoch {next_epoch}"));
    let flip = async {
        install_retry(new, next_epoch, vnodes, next).await?;
        for n in nodes {
            install_retry(n, next_epoch, vnodes, next).await?;
        }
        Ok::<(), String>(())
    }
        .await;
    if let Err(e) = flip {
        return Err(format!("the switch to epoch {next_epoch} did not finish ({e}); the cluster needs attention"));
    }

    // 6. Tell routers.
    state.publish(next_epoch, next.to_vec());
    let frozen_for = t_freeze.elapsed();

    // 7. The old copies are unreachable now; free them.
    for n in nodes {
        if let Err(e) = call(n, &cmd(&["XDROP"])).await {
            eprintln!("could not delete moved keys on {e}");
        }
    }
    let ms = |d: Duration| d.as_millis();
    Ok(format!(
        "{new} added at epoch {next_epoch}, {moved} keys moved \
         (fence {} ms; writes to moving keys were held {} ms: freeze+copy {} ms, flip {} ms; cleanup {} ms)",
        ms(fenced),
        ms(frozen_for),
        ms(copy_done),
        ms(frozen_for - copy_done),
        ms(t0.elapsed() - fenced - frozen_for),
    ))
}

pub async fn remove_node(state: &State, gone: &str) -> Result<String, String> {
    let _one_change_at_a_time = state.change.lock().await;
    let cur = state.snapshot();
    let (epoch, vnodes, nodes) = (cur.epoch, cur.vnodes, cur.nodes);
    if !nodes.iter().any(|n| n == gone) {
        return Err(format!("{gone} is not in the cluster"));
    }
    let next: Vec<String> = nodes.iter().filter(|n| n.as_str() != gone).cloned().collect();
    if next.is_empty() {
        return Err("cannot remove the last node".into());
    }
    let next_ring = Ring::new(&next, vnodes)?;
    let next_epoch = epoch + 1;

    let result = remove_node_inner(state, gone, epoch, vnodes, &nodes, &next, &next_ring, next_epoch).await;
    if result.is_err() {
        state.set_progress("none");
    }
    result
}

#[allow(clippy::too_many_arguments)]
async fn remove_node_inner(
    state: &State,
    gone: &str,
    epoch: u64,
    vnodes: usize,
    nodes: &[String],
    next: &[String],
    next_ring: &Ring,
    next_epoch: u64,
) -> Result<String, String> {
    state.set_progress(format!("removing {gone}: fencing the nodes"));
    for n in nodes {
        install(n, epoch, vnodes, nodes).await?;
    }

    let copied = async {
        state.set_progress(format!("removing {gone}: freezing its keys"));
        freeze(gone, next_epoch, vnodes, next).await?;
        state.set_progress(format!("removing {gone}: copying its keys"));
        // One dump, then each receiving node gets its share at the same time.
        let mut by_owner: std::collections::HashMap<String, Vec<Entry>> = Default::default();
        for entry in dump(gone).await? {
            by_owner.entry(next_ring.owner(&entry.0).to_string()).or_default().push(entry);
        }
        all(by_owner.into_iter().map(|(dst, entries)| load_all(dst, entries)).collect()).await
    }
        .await;
    let moved = match copied {
        Ok(m) => m,
        Err(e) => {
            unfreeze_all(nodes).await;
            // Copies already loaded elsewhere are keys those nodes do not own: drop them.
            for n in next {
                let _ = call(n, &cmd(&["XDROP"])).await;
            }
            return Err(format!("remove-node aborted, nothing changed: {e}"));
        }
    };

    // Flip: the nodes that receive keys first, the leaving node last.
    state.set_progress(format!("removing {gone}: switching to epoch {next_epoch}"));
    let flip = async {
        for n in next {
            install_retry(n, next_epoch, vnodes, next).await?;
        }
        install_retry(gone, next_epoch, vnodes, next).await?;
        Ok::<(), String>(())
    }
        .await;
    if let Err(e) = flip {
        return Err(format!("the switch to epoch {next_epoch} did not finish ({e}); the cluster needs attention"));
    }

    state.publish(next_epoch, next.to_vec());

    if let Err(e) = call(gone, &cmd(&["XDROP"])).await {
        eprintln!("could not empty {e}");
    }
    Ok(format!("{gone} removed at epoch {next_epoch}, {moved} keys moved"))
}