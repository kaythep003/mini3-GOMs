use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use clap::{Parser, Subcommand};
use cluster::client::Client;
use cluster::ring::{key_hash, Ring};
use micro_redis::frame::Frame;

#[derive(Parser)]
#[command(name = "experiments", about = "Experiments for the Mini 3 README")]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Keys per node as the number of virtual nodes varies
    Balance {
        #[arg(long, default_value_t = 100_000)]
        keys: usize,
        /// Cluster size
        #[arg(long, default_value_t = 5)]
        nodes: usize,
        #[arg(long, value_delimiter = ',', default_values_t = [1usize, 10, 100, 1000])]
        vnodes: Vec<usize>,
        /// Different node-name sets to average over (placement is random-looking)
        #[arg(long, default_value_t = 30)]
        trials: usize,
        /// Write balance.csv here
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
    /// Fraction of keys that change owner when a node is added or removed
    Movement {
        #[arg(long, default_value_t = 100_000)]
        keys: usize,
        #[arg(long, default_value_t = 100)]
        vnodes: usize,
        /// Largest cluster size to try (starts at 2)
        #[arg(long, default_value_t = 10)]
        max_nodes: usize,
        #[arg(long, default_value_t = 30)]
        trials: usize,
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
    /// p50 / p99 latency of moving and non-moving keys while a node is added
    Latency {
        /// A router to send the load to
        #[arg(long, default_value = "127.0.0.1:6379")]
        router: String,
        #[arg(long, default_value = "127.0.0.1:7000")]
        coordinator: String,
        /// The storage nodes currently in the cluster
        #[arg(long = "node", required = true)]
        nodes: Vec<String>,
        /// A running, empty storage node to add
        #[arg(long)]
        new_node: String,
        #[arg(long, default_value_t = 100)]
        vnodes: usize,
        /// Keys to load first (more keys, longer migration)
        #[arg(long, default_value_t = 50_000)]
        keys: usize,
        /// Value size in bytes
        #[arg(long, default_value_t = 100)]
        value_size: usize,
        /// Clients, split evenly into moving-key writers, moving-key readers and not-moving-key clients
        #[arg(long, default_value_t = 24)]
        clients: usize,
        /// Seconds of load before the node is added
        #[arg(long, default_value_t = 3)]
        before: u64,
        /// Seconds of load after the node is added
        #[arg(long, default_value_t = 3)]
        after: u64,
        /// Fraction of the not-moving-key clients' operations that are writes
        #[arg(long, default_value_t = 0.5)]
        write_frac: f64,
        #[arg(long)]
        out_dir: Option<PathBuf>,
    },
}

fn key(i: usize) -> String {
    format!("key:{i}")
}

fn node_names(trial: usize, n: usize) -> Vec<String> {
    (0..n).map(|i| format!("10.0.{trial}.{i}:7000")).collect()
}

fn write_csv(dir: &Option<PathBuf>, name: &str, text: &str) {
    if let Some(dir) = dir {
        std::fs::create_dir_all(dir).unwrap();
        std::fs::write(dir.join(name), text).unwrap();
        eprintln!("wrote {}", dir.join(name).display());
    }
}

// ---------------------------------------------------------------- balance

fn balance(keys: usize, nodes: usize, vnodes: &[usize], trials: usize, out: &Option<PathBuf>) {
    println!("## Balance: {keys} keys over {nodes} nodes, mean of {trials} trials\n");
    println!("| vnodes/node | fullest / average (mean) | fullest / average (worst trial) | emptiest / average (mean) |");
    println!("|---:|---:|---:|---:|");
    let mut csv = String::from("vnodes,max_over_avg_mean,max_over_avg_worst,min_over_avg_mean\n");
    for &v in vnodes {
        let (mut sum_max, mut worst, mut sum_min) = (0.0f64, 0.0f64, 0.0f64);
        for t in 0..trials {
            let ring = Ring::new(&node_names(t, nodes), v).unwrap();
            let mut count = vec![0usize; nodes];
            for i in 0..keys {
                let owner = ring.owner(key(i).as_bytes());
                let idx = ring.nodes().iter().position(|n| n == owner).unwrap();
                count[idx] += 1;
            }
            let avg = keys as f64 / nodes as f64;
            let max = *count.iter().max().unwrap() as f64 / avg;
            let min = *count.iter().min().unwrap() as f64 / avg;
            sum_max += max;
            sum_min += min;
            worst = worst.max(max);
        }
        let (m, mn) = (sum_max / trials as f64, sum_min / trials as f64);
        println!("| {v} | {m:.2} | {worst:.2} | {mn:.2} |");
        csv += &format!("{v},{m:.4},{worst:.4},{mn:.4}\n");
    }
    println!();
    write_csv(out, "balance.csv", &csv);
}

// --------------------------------------------------------------- movement

fn movement(keys: usize, vnodes: usize, max_nodes: usize, trials: usize, out: &Option<PathBuf>) {
    println!("## Movement: {keys} keys, {vnodes} vnodes/node, mean of {trials} trials\n");
    println!("Fraction of keys that change owner when one node is added. Removing a node is the");
    println!("same change in reverse, so it moves exactly the same fraction.\n");
    println!("| change | ring | ideal | hash mod N |");
    println!("|---|---:|---:|---:|");
    let mut csv = String::from("change,nodes_before,ring,ideal,mod_n\n");
    let hashes: Vec<u64> = (0..keys).map(|i| key_hash(key(i).as_bytes())).collect();
    for n in 2..=max_nodes {
        for (label, from, to) in [("add", n, n + 1)] {
            let mut ring_sum = 0.0;
            for t in 0..trials {
                let names = node_names(t, n + 1);
                let small = Ring::new(&names[..n], vnodes).unwrap();
                let big = Ring::new(&names, vnodes).unwrap();
                let (a, b) = if label == "add" { (&small, &big) } else { (&big, &small) };
                let moved = hashes.iter().filter(|&&h| a.owner_of_hash(h) != b.owner_of_hash(h)).count();
                ring_sum += moved as f64 / keys as f64;
            }
            let ring = ring_sum / trials as f64;
            // Ideal: the new node takes an equal share from everyone.
            let big_n = from.max(to) as f64;
            let ideal = 1.0 / big_n;
            // Naive hash mod N: node index = hash % N.
            let moved_mod = hashes.iter().filter(|&&h| h % from as u64 != h % to as u64).count();
            let modn = moved_mod as f64 / keys as f64;
            println!("| {label} {from}→{to} | {ring:.3} | {ideal:.3} | {modn:.3} |");
            csv += &format!("{label},{from},{ring:.5},{ideal:.5},{modn:.5}\n");
        }
    }
    println!();
    write_csv(out, "movement.csv", &csv);
}

// ---------------------------------------------------------------- latency

/// What a client was doing. Each client sticks to one class, so a client that is
/// stuck waiting on a moving key cannot hide how fast the other classes are.
const MOVING_WRITE: u8 = 0;
const MOVING_READ: u8 = 1;
const NOT_MOVING: u8 = 2;
const CLASS_NAMES: [&str; 3] = ["moving keys (writes)", "moving keys (reads)", "not-moving keys"];

struct Sample {
    start: Duration,
    micros: u32,
    class: u8,
    is_error: bool,
}

fn percentile(sorted: &[u32], p: f64) -> f64 {
    if sorted.is_empty() {
        return f64::NAN;
    }
    let idx = ((p * sorted.len() as f64).ceil() as usize).clamp(1, sorted.len()) - 1;
    sorted[idx] as f64 / 1000.0
}

struct LatencyArgs {
    router: String,
    coordinator: String,
    nodes: Vec<String>,
    new_node: String,
    vnodes: usize,
    keys: usize,
    value_size: usize,
    clients: usize,
    before: u64,
    after: u64,
    write_frac: f64,
    out: Option<PathBuf>,
}

async fn latency(a: LatencyArgs) {
    // Which keys will move: those whose owner differs between the two rings.
    let old = Ring::new(&a.nodes, a.vnodes).unwrap();
    let mut next_nodes = a.nodes.clone();
    next_nodes.push(a.new_node.clone());
    let new = Ring::new(&next_nodes, a.vnodes).unwrap();
    let moving: Arc<Vec<bool>> = Arc::new(
        (0..a.keys)
            .map(|i| old.owner(key(i).as_bytes()) != new.owner(key(i).as_bytes()))
            .collect(),
    );
    let n_moving = moving.iter().filter(|m| **m).count();
    eprintln!("{} keys, {} of them ({:.1}%) will move", a.keys, n_moving, 100.0 * n_moving as f64 / a.keys as f64);

    // Load the data through the router.
    eprintln!("loading...");
    let value = "x".repeat(a.value_size);
    let loaders = 8;
    let mut tasks = Vec::new();
    for l in 0..loaders {
        let (router, value) = (a.router.clone(), value.clone());
        let range: Vec<usize> = (0..a.keys).filter(|i| i % loaders == l).collect();
        tasks.push(tokio::spawn(async move {
            let mut c = Client::connect(&router).await.unwrap();
            for i in range {
                let r = c.call(&["SET", &key(i), &value]).await.unwrap();
                assert_eq!(r, Frame::simple("OK"), "loading failed: {r:?}");
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    // Load, with the node added in the middle.
    let moving_keys: Arc<Vec<usize>> = Arc::new((0..a.keys).filter(|&i| moving[i]).collect());
    let stable_keys: Arc<Vec<usize>> = Arc::new((0..a.keys).filter(|&i| !moving[i]).collect());
    let stop = Arc::new(AtomicBool::new(false));
    let t0 = Instant::now();
    let mut workers = Vec::new();
    for w in 0..a.clients {
        let (router, stop, value) = (a.router.clone(), stop.clone(), value.clone());
        let class = (w % 3) as u8;
        let pool = if class == NOT_MOVING { stable_keys.clone() } else { moving_keys.clone() };
        let write_frac = a.write_frac;
        workers.push(tokio::spawn(async move {
            let mut c = Client::connect(&router).await.unwrap();
            let mut rng = 0x9E3779B97F4A7C15u64 ^ ((w as u64 + 1) * 0xD1B54A32D192ED03);
            let mut samples = Vec::new();
            while !stop.load(Ordering::Relaxed) {
                // xorshift64
                rng ^= rng << 13;
                rng ^= rng >> 7;
                rng ^= rng << 17;
                let k = key(pool[(rng % pool.len() as u64) as usize]);
                let write = match class {
                    MOVING_WRITE => true,
                    MOVING_READ => false,
                    _ => ((rng >> 32) as f64 / u32::MAX as f64) < write_frac,
                };
                let begin = Instant::now();
                let reply = if write {
                    c.call(&["SET", &k, &value]).await
                } else {
                    c.call(&["GET", &k]).await
                };
                let took = begin.elapsed();
                let is_error = !matches!(&reply, Ok(f) if !matches!(f, Frame::Error(_)));
                samples.push(Sample {
                    start: begin - t0,
                    micros: took.as_micros().min(u32::MAX as u128) as u32,
                    class,
                    is_error,
                });
            }
            samples
        }));
    }

    tokio::time::sleep(Duration::from_secs(a.before)).await;
    let mig_start = t0.elapsed();
    eprintln!("adding {} ...", a.new_node);
    let mut ctl = Client::connect(&a.coordinator).await.unwrap();
    let reply = ctl.call(&["ADDNODE", &a.new_node]).await.unwrap();
    let mig_end = t0.elapsed();
    eprintln!("coordinator: {reply:?}");
    assert!(matches!(&reply, Frame::Simple(_)), "add-node failed");
    tokio::time::sleep(Duration::from_secs(a.after)).await;
    stop.store(true, Ordering::Relaxed);

    let mut samples = Vec::new();
    for w in workers {
        samples.extend(w.await.unwrap());
    }

    println!(
        "## Latency while a node is added: {} keys ({} bytes), {} clients\n",
        a.keys, a.value_size, a.clients
    );
    println!(
        "Migration took {:.0} ms ({} of {} keys moved). Latencies in milliseconds.\n",
        (mig_end - mig_start).as_secs_f64() * 1000.0,
        n_moving,
        a.keys
    );
    println!("| phase | operations | requests | p50 | p99 | max | errors |");
    println!("|---|---|---:|---:|---:|---:|---:|");
    let mut csv = String::from("phase,operations,requests,p50_ms,p99_ms,max_ms,errors\n");
    for (phase, from, to) in [
        ("before", Duration::ZERO, mig_start),
        ("during", mig_start, mig_end),
        ("after", mig_end, Duration::MAX),
    ] {
        for (class, label) in CLASS_NAMES.iter().enumerate() {
            let mut ms: Vec<u32> = Vec::new();
            let mut errors = 0;
            for s in samples.iter().filter(|s| s.class == class as u8 && s.start >= from && s.start < to) {
                ms.push(s.micros);
                errors += s.is_error as usize;
            }
            ms.sort_unstable();
            let max = ms.last().map_or(f64::NAN, |m| *m as f64 / 1000.0);
            let (p50, p99) = (percentile(&ms, 0.50), percentile(&ms, 0.99));
            println!("| {phase} | {label} | {} | {p50:.2} | {p99:.2} | {max:.2} | {errors} |", ms.len());
            csv += &format!("{phase},{label},{},{p50:.3},{p99:.3},{max:.3},{errors}\n", ms.len());
        }
    }
    println!();
    write_csv(&a.out, "latency.csv", &csv);
}

#[tokio::main]
async fn main() {
    match Cli::parse().cmd {
        Cmd::Balance { keys, nodes, vnodes, trials, out_dir } => balance(keys, nodes, &vnodes, trials, &out_dir),
        Cmd::Movement { keys, vnodes, max_nodes, trials, out_dir } => movement(keys, vnodes, max_nodes, trials, &out_dir),
        Cmd::Latency {
            router, coordinator, nodes, new_node, vnodes, keys, value_size, clients, before, after, write_frac, out_dir,
        } => {
            latency(LatencyArgs {
                router, coordinator, nodes, new_node, vnodes, keys, value_size, clients, before, after, write_frac,
                out: out_dir,
            })
                .await
        }
    }
}
