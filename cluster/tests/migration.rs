use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use cluster::client::Client;
use cluster::coordinator::{self, Config};
use cluster::proto::RingInfo;
use cluster::ring::Ring;
use micro_redis::frame::Frame;
use tokio::net::TcpListener;

async fn listener() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap().to_string();
    (l, a)
}

async fn node() -> String {
    let (l, a) = listener().await;
    tokio::spawn(micro_redis::serve(l));
    a
}

struct Cluster {
    nodes: Vec<String>,
    coordinator: String,
    routers: Vec<String>,
}

async fn start(n: usize) -> Cluster {
    let mut nodes = Vec::new();
    for _ in 0..n {
        nodes.push(node().await);
    }
    let (cl, coordinator) = listener().await;
    tokio::spawn(coordinator::serve(cl, Config { nodes: nodes.clone(), vnodes: 100 }));
    for n in &nodes {
        let mut c = Client::connect(n).await.unwrap();
        for _ in 0..100 {
            if c.call(&["XEPOCH"]).await.unwrap() == Frame::Integer(1) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let mut routers = Vec::new();
    for _ in 0..2 {
        let (rl, r) = listener().await;
        tokio::spawn(cluster::router::serve(rl, coordinator.clone()));
        let mut c = Client::connect(&r).await.unwrap();
        assert_eq!(c.call(&["PING"]).await.unwrap(), Frame::simple("PONG"));
        routers.push(r);
    }
    Cluster { nodes, coordinator, routers }
}

async fn ctl(c: &Cluster, command: &str, addr: &str) -> Frame {
    let mut ctl = Client::connect(&c.coordinator).await.unwrap();
    ctl.call(&[command, addr]).await.unwrap()
}

async fn ring_info(c: &Cluster) -> RingInfo {
    let mut ctl = Client::connect(&c.coordinator).await.unwrap();
    RingInfo::from_frame(ctl.call(&["RING"]).await.unwrap()).unwrap()
}

async fn dbsize(addr: &str) -> i64 {
    let mut d = Client::connect(addr).await.unwrap();
    let Frame::Integer(n) = d.call(&["DBSIZE"]).await.unwrap() else { panic!() };
    n
}

fn is_ok(f: &Frame) -> bool {
    matches!(f, Frame::Simple(s) if s.starts_with("OK"))
}

fn is_err(f: &Frame, prefix: &str) -> bool {
    matches!(f, Frame::Error(e) if e.starts_with(prefix))
}


async fn fill(router: &str, n: usize) -> (HashMap<String, String>, HashMap<String, Vec<String>>) {
    let mut r = Client::connect(router).await.unwrap();
    let mut strings = HashMap::new();
    let mut lists: HashMap<String, Vec<String>> = HashMap::new();
    for i in 0..n {
        let (k, v) = (format!("key:{i}"), format!("value-{i}"));
        assert_eq!(r.call(&["SET", &k, &v]).await.unwrap(), Frame::simple("OK"));
        strings.insert(k, v);
    }
    for l in 0..10 {
        let name = format!("list:{l}");
        for i in 0..20 {
            let item = format!("{name}#{i}");
            assert!(matches!(r.call(&["RPUSH", &name, &item]).await.unwrap(), Frame::Integer(_)));
            lists.entry(name.clone()).or_default().push(item);
        }
    }
    (strings, lists)
}


async fn check_contents(
    c: &Cluster,
    members: &[String],
    strings: &HashMap<String, String>,
    lists: &HashMap<String, Vec<String>>,
) {
    let info = ring_info(c).await;
    let mut sorted = members.to_vec();
    sorted.sort();
    assert_eq!(info.nodes, sorted);
    let ring = Ring::new(&info.nodes, info.vnodes).unwrap();

    let mut r = Client::connect(&c.routers[1]).await.unwrap();
    for (k, v) in strings {
        assert_eq!(r.call(&["GET", k]).await.unwrap(), Frame::bulk(v.as_str()), "{k}");
        let mut owner = Client::connect(ring.owner(k.as_bytes())).await.unwrap();
        assert_eq!(owner.call(&["GET", k]).await.unwrap(), Frame::bulk(v.as_str()));
    }
    for (name, items) in lists {
        let want = Frame::Array(items.iter().map(|i| Frame::bulk(i.as_str())).collect());
        assert_eq!(r.call(&["LRANGE", name, "0", "-1"]).await.unwrap(), want, "{name}");
        assert_eq!(r.call(&["LLEN", name]).await.unwrap(), Frame::Integer(items.len() as i64));
    }

    let mut total = 0;
    for m in members {
        total += dbsize(m).await;
    }
    assert_eq!(total as usize, strings.len() + lists.len());
}

#[tokio::test]
async fn add_node_moves_exactly_the_keys_the_new_ring_gives_it() {
    let mut c = start(3).await;
    let (strings, lists) = fill(&c.routers[0], 300).await;
    let new = node().await;

    let reply = ctl(&c, "ADDNODE", &new).await;
    assert!(is_ok(&reply), "{reply:?}");
    assert_eq!(ring_info(&c).await.epoch, 2);

    c.nodes.push(new.clone());
    check_contents(&c, &c.nodes.clone(), &strings, &lists).await;
    assert!(dbsize(&new).await > 0, "the new node got no keys");


    let mut r = Client::connect(&c.routers[0]).await.unwrap();
    assert_eq!(r.call(&["GET", "key:7"]).await.unwrap(), Frame::bulk("value-7"));
}

#[tokio::test]
async fn remove_node_gives_all_its_keys_to_the_others_and_empties_it() {
    let mut c = start(4).await;
    let (strings, lists) = fill(&c.routers[0], 300).await;
    let gone = c.nodes[1].clone();
    assert!(dbsize(&gone).await > 0);

    let reply = ctl(&c, "REMOVENODE", &gone).await;
    assert!(is_ok(&reply), "{reply:?}");
    assert_eq!(ring_info(&c).await.epoch, 2);
    assert_eq!(dbsize(&gone).await, 0);

    c.nodes.retain(|n| *n != gone);
    check_contents(&c, &c.nodes.clone(), &strings, &lists).await;


    let mut d = Client::connect(&gone).await.unwrap();
    assert!(is_err(&d.call(&["GET", "key:1"]).await.unwrap(), "MOVED 2"));
}

#[tokio::test]
async fn add_then_remove_the_same_node_comes_back_clean() {
    let mut c = start(3).await;
    let (strings, lists) = fill(&c.routers[0], 200).await;
    let extra = node().await;

    assert!(is_ok(&ctl(&c, "ADDNODE", &extra).await));
    assert!(is_ok(&ctl(&c, "REMOVENODE", &extra).await));
    assert_eq!(ring_info(&c).await.epoch, 3);
    assert_eq!(dbsize(&extra).await, 0);
    check_contents(&c, &c.nodes.clone(), &strings, &lists).await;


    assert!(is_ok(&ctl(&c, "ADDNODE", &extra).await));
    c.nodes.push(extra);
    check_contents(&c, &c.nodes.clone(), &strings, &lists).await;
}

#[tokio::test]
async fn bad_membership_changes_are_refused_and_change_nothing() {
    let c = start(3).await;
    let (strings, lists) = fill(&c.routers[0], 100).await;

    assert!(is_err(&ctl(&c, "ADDNODE", &c.nodes[0]).await, "ERR")); // already a member
    assert!(is_err(&ctl(&c, "REMOVENODE", "127.0.0.1:1").await, "ERR")); // not a member
    assert!(is_err(&ctl(&c, "ADDNODE", "127.0.0.1:1").await, "ERR")); // nobody there

    let full = node().await; // a node that already holds data
    Client::connect(&full).await.unwrap().call(&["SET", "x", "1"]).await.unwrap();
    assert!(is_err(&ctl(&c, "ADDNODE", &full).await, "ERR"));

    assert_eq!(ring_info(&c).await.epoch, 1);
    check_contents(&c, &c.nodes.clone(), &strings, &lists).await;
    let mut r = Client::connect(&c.routers[0]).await.unwrap();
    assert_eq!(r.call(&["SET", "after", "ok"]).await.unwrap(), Frame::simple("OK"));
}

#[tokio::test]
async fn the_last_node_cannot_be_removed() {
    let c = start(1).await;
    assert!(is_err(&ctl(&c, "REMOVENODE", &c.nodes[0]).await, "ERR"));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn writers_never_see_errors_or_lose_writes_while_membership_changes() {
    let c = start(3).await;
    let stop = Arc::new(AtomicBool::new(false));
    let ops = Arc::new(AtomicUsize::new(0));

    const WRITERS: usize = 6;
    const LISTS: usize = 8;
    const KEYS: usize = 16;

    let mut tasks = Vec::new();
    for w in 0..WRITERS {
        let router = c.routers[w % 2].clone();
        let (stop, ops) = (stop.clone(), ops.clone());
        tasks.push(tokio::spawn(async move {
            let mut r = Client::connect(&router).await.unwrap();
            let mut last: HashMap<String, String> = HashMap::new();
            let mut pushed: HashMap<String, Vec<String>> = HashMap::new();
            let mut i = 0usize;
            while !stop.load(Ordering::Relaxed) {
                let k = format!("s{w}-{}", i % KEYS);
                let v = format!("{w}:{i}");
                let reply = r.call(&["SET", &k, &v]).await.unwrap();
                assert_eq!(reply, Frame::simple("OK"), "SET got {reply:?}");
                last.insert(k.clone(), v);

                let l = format!("l{}", i % LISTS);
                let item = format!("w{w}-{i}");
                let reply = r.call(&["RPUSH", &l, &item]).await.unwrap();
                assert!(matches!(reply, Frame::Integer(_)), "RPUSH got {reply:?}");
                pushed.entry(l.clone()).or_default().push(item);

                let reply = r.call(&["GET", &k]).await.unwrap();
                assert_eq!(reply, Frame::bulk(last[&k].as_str()), "GET {k}");
                let reply = r.call(&["LLEN", &l]).await.unwrap();
                assert!(matches!(reply, Frame::Integer(n) if n >= pushed[&l].len() as i64), "LLEN got {reply:?}");
                i += 1;
                ops.fetch_add(1, Ordering::Relaxed);
            }
            (last, pushed)
        }));
    }

    tokio::time::sleep(Duration::from_millis(300)).await;
    let (n4, n5) = (node().await, node().await);
    assert!(is_ok(&ctl(&c, "ADDNODE", &n4).await));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_ok(&ctl(&c, "REMOVENODE", &c.nodes[0]).await));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_ok(&ctl(&c, "ADDNODE", &n5).await));
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(is_ok(&ctl(&c, "REMOVENODE", &n4).await));
    tokio::time::sleep(Duration::from_millis(200)).await;
    stop.store(true, Ordering::Relaxed);

    let mut expect_last: HashMap<String, String> = HashMap::new();
    let mut expect_items: HashMap<String, Vec<String>> = HashMap::new();
    for t in tasks {
        let (last, pushed) = t.await.unwrap();
        expect_last.extend(last);
        for (l, items) in pushed {
            expect_items.entry(l).or_default().extend(items);
        }
    }
    assert!(ops.load(Ordering::Relaxed) > 200, "the writers hardly ran");
    assert_eq!(ring_info(&c).await.epoch, 5);

    let mut r = Client::connect(&c.routers[1]).await.unwrap();
    for (k, v) in &expect_last {
        assert_eq!(r.call(&["GET", k]).await.unwrap(), Frame::bulk(v.as_str()), "lost write on {k}");
    }
    for (l, items) in &expect_items {
        let Frame::Array(got) = r.call(&["LRANGE", l, "0", "-1"]).await.unwrap() else { panic!() };
        let got: Vec<String> = got
            .into_iter()
            .map(|f| match f {
                Frame::Bulk(b) => String::from_utf8(b).unwrap(),
                other => panic!("{other:?}"),
            })
            .collect();
        let unique: HashSet<_> = got.iter().collect();
        assert_eq!(unique.len(), got.len(), "duplicate items in {l}");
        assert_eq!(got.len(), items.len(), "{l} has the wrong length");
        for item in items {
            assert!(unique.contains(item), "{item} was acknowledged but is missing from {l}");
        }

        for w in 0..WRITERS {
            let prefix = format!("w{w}-");
            let mine: Vec<&String> = got.iter().filter(|g| g.starts_with(&prefix)).collect();
            let wanted: Vec<&String> = items.iter().filter(|g| g.starts_with(&prefix)).collect();
            assert_eq!(mine, wanted, "writer {w}'s order in {l}");
        }
    }

    let info = ring_info(&c).await;
    let mut total = 0;
    for n in &info.nodes {
        total += dbsize(n).await;
    }
    assert_eq!(total as usize, expect_last.len() + expect_items.len());
}
