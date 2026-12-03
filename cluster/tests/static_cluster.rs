use cluster::client::Client;
use cluster::coordinator::{self, Config};
use cluster::proto::{RingInfo, StatusInfo};
use cluster::ring::Ring;
use micro_redis::frame::Frame;
use tokio::net::TcpListener;

struct Cluster {
    nodes: Vec<String>,
    coordinator: String,
    router: String,
}

async fn listener() -> (TcpListener, String) {
    let l = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let a = l.local_addr().unwrap().to_string();
    (l, a)
}

async fn start(n: usize) -> Cluster {
    let mut nodes = Vec::new();
    for _ in 0..n {
        let (l, a) = listener().await;
        tokio::spawn(micro_redis::serve(l));
        nodes.push(a);
    }
    start_with(nodes).await
}

async fn start_with(nodes: Vec<String>) -> Cluster {
    let (cl, coordinator) = listener().await;
    tokio::spawn(coordinator::serve(cl, Config { nodes: nodes.clone(), vnodes: 100 }));
    let (rl, router) = listener().await;
    tokio::spawn(cluster::router::serve(rl, coordinator.clone()));
    // The coordinator gives every node the ring in the background; wait for it.
    for n in &nodes {
        let mut c = Client::connect(n).await.unwrap();
        for _ in 0..100 {
            if c.call(&["XEPOCH"]).await.unwrap() == Frame::Integer(1) {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    }

    let mut c = Client::connect(&router).await.unwrap();
    assert_eq!(c.call(&["PING"]).await.unwrap(), Frame::simple("PONG"));
    Cluster { nodes, coordinator, router }
}

fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

fn is_err(f: &Frame, prefix: &str) -> bool {
    matches!(f, Frame::Error(e) if e.starts_with(prefix))
}

#[tokio::test]
async fn router_answers_ping_select_and_rejects_bad_commands() {
    let c = start(3).await;
    let mut r = Client::connect(&c.router).await.unwrap();
    assert_eq!(r.call(&["PING", "hi"]).await.unwrap(), Frame::bulk("hi"));
    assert_eq!(r.call(&["SELECT", "0"]).await.unwrap(), Frame::simple("OK"));
    assert!(is_err(&r.call(&["SELECT", "3"]).await.unwrap(), "ERR DB index"));
    assert!(is_err(&r.call(&["BLPOP", "k", "0"]).await.unwrap(), "ERR unknown command"));
    assert!(is_err(&r.call(&["GET"]).await.unwrap(), "ERR wrong number of arguments"));
    assert!(is_err(&r.call(&["SET", "k"]).await.unwrap(), "ERR wrong number of arguments"));
    assert_eq!(r.call(&["PING"]).await.unwrap(), Frame::simple("PONG"));
}

#[tokio::test]
async fn keys_land_on_their_ring_owner_and_dbsize_adds_up() {
    let c = start(3).await;
    let ring = Ring::new(&c.nodes, 100).unwrap();
    let mut r = Client::connect(&c.router).await.unwrap();
    const N: usize = 300;
    for i in 0..N {
        let k = format!("key:{i}");
        assert_eq!(r.call(&["SET", &k, &format!("v{i}")]).await.unwrap(), Frame::simple("OK"));
    }
    for i in 0..N {
        let k = format!("key:{i}");
        assert_eq!(r.call(&["GET", &k]).await.unwrap(), Frame::bulk(format!("v{i}")));
        // Ask the owner directly, and a node that is not the owner.
        let owner = ring.owner(k.as_bytes());
        let mut direct = Client::connect(owner).await.unwrap();
        assert_eq!(direct.call(&["GET", &k]).await.unwrap(), Frame::bulk(format!("v{i}")));
        let other = c.nodes.iter().find(|n| n.as_str() != owner).unwrap();
        let mut elsewhere = Client::connect(other).await.unwrap();
        // A node refuses keys it does not own.
        assert!(is_err(&elsewhere.call(&["GET", &k]).await.unwrap(), "MOVED 1"));
    }
    let mut total = 0;
    for n in &c.nodes {
        let mut d = Client::connect(n).await.unwrap();
        let Frame::Integer(k) = d.call(&["DBSIZE"]).await.unwrap() else { panic!() };
        assert!(k > 0, "node {n} got no keys");
        total += k;
    }
    assert_eq!(total, N as i64);
}

#[tokio::test]
async fn lists_and_exists_work_through_the_router() {
    let c = start(3).await;
    let mut r = Client::connect(&c.router).await.unwrap();
    assert_eq!(r.call(&["RPUSH", "l", "a", "b"]).await.unwrap(), int(2));
    assert_eq!(r.call(&["LPUSH", "l", "z"]).await.unwrap(), int(3));
    assert_eq!(r.call(&["LLEN", "l"]).await.unwrap(), int(3));
    assert_eq!(
        r.call(&["LRANGE", "l", "0", "-1"]).await.unwrap(),
        Frame::Array(vec![Frame::bulk("z"), Frame::bulk("a"), Frame::bulk("b")])
    );
    assert!(is_err(&r.call(&["GET", "l"]).await.unwrap(), "WRONGTYPE"));


    for i in 0..30 {
        r.call(&["SET", &format!("e{i}"), "1"]).await.unwrap();
    }
    let mut args: Vec<String> = vec!["EXISTS".into()];
    args.extend((0..30).map(|i| format!("e{i}")));
    args.push("missing".into());
    args.push("e0".into()); // duplicates count twice
    assert_eq!(r.call(&args).await.unwrap(), int(31));
}

#[tokio::test]
async fn router_keeps_pipelined_replies_in_order() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let c = start(3).await;
    let mut s = tokio::net::TcpStream::connect(&c.router).await.unwrap();
    let mut batch = Vec::new();
    let mut expected = Vec::new();
    for i in 0..50 {
        let (k, v) = (format!("p{i}"), format!("v{i}"));
        for cmd in [vec!["SET", &k, &v], vec!["GET", &k]] {
            batch.extend(Frame::Array(cmd.iter().map(|p| Frame::bulk(p.as_bytes())).collect()).to_bytes());
        }
        expected.extend(b"+OK\r\n");
        expected.extend(format!("${}\r\n{}\r\n", v.len(), v).into_bytes());
    }
    s.write_all(&batch).await.unwrap();
    let mut got = vec![0u8; expected.len()];
    tokio::time::timeout(std::time::Duration::from_secs(5), s.read_exact(&mut got))
        .await
        .expect("timed out")
        .unwrap();
    assert_eq!(got, expected);
}

#[tokio::test]
async fn coordinator_reports_ring_and_status() {
    let c = start(3).await;
    let mut r = Client::connect(&c.router).await.unwrap();
    for i in 0..20 {
        r.call(&["SET", &format!("s{i}"), "x"]).await.unwrap();
    }
    let mut ctl = Client::connect(&c.coordinator).await.unwrap();
    let info = RingInfo::from_frame(ctl.call(&["RING"]).await.unwrap()).unwrap();
    assert_eq!(info.epoch, 1);
    assert_eq!(info.vnodes, 100);
    let mut sorted = c.nodes.clone();
    sorted.sort();
    assert_eq!(info.nodes, sorted);

    let st = StatusInfo::from_frame(ctl.call(&["STATUS"]).await.unwrap()).unwrap();
    assert_eq!(st.nodes.len(), 3);
    assert_eq!(st.nodes.iter().map(|n| n.keys.unwrap()).sum::<u64>(), 20);
    assert!(is_err(&ctl.call(&["BOGUS"]).await.unwrap(), "ERR unknown command"));
}

#[tokio::test]
async fn status_marks_a_dead_node_unreachable() {
    let (dead_l, dead) = listener().await;
    drop(dead_l);
    let (l, live) = listener().await;
    tokio::spawn(micro_redis::serve(l));
    let (cl, coord) = listener().await;
    tokio::spawn(coordinator::serve(cl, Config { nodes: vec![live.clone(), dead.clone()], vnodes: 10 }));
    let mut ctl = Client::connect(&coord).await.unwrap();
    let st = StatusInfo::from_frame(ctl.call(&["STATUS"]).await.unwrap()).unwrap();
    let find = |a: &str| st.nodes.iter().find(|n| n.addr == a).unwrap().keys;
    assert_eq!(find(&live), Some(0));
    assert_eq!(find(&dead), None);
}

#[tokio::test]
async fn coordinator_rejects_an_empty_node_list() {
    let (l, _) = listener().await;
    let r = coordinator::serve(l, Config { nodes: vec![], vnodes: 100 }).await;
    assert!(r.is_err());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_through_two_routers_lose_nothing() {
    let c = start(3).await;
    let (rl, router2) = listener().await;
    tokio::spawn(cluster::router::serve(rl, c.coordinator.clone()));
    let routers = [c.router.clone(), router2];

    let mut tasks = Vec::new();
    for w in 0..8usize {
        let addr = routers[w % 2].clone();
        tasks.push(tokio::spawn(async move {
            let mut r = Client::connect(&addr).await.unwrap();
            for i in 0..50 {
                let item = format!("w{w}-{i}");
                assert!(matches!(r.call(&["RPUSH", "shared", &item]).await.unwrap(), Frame::Integer(_)));
                assert_eq!(r.call(&["SET", &format!("k{w}-{i}"), "v"]).await.unwrap(), Frame::simple("OK"));
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }
    let mut r = Client::connect(&routers[1]).await.unwrap();
    assert_eq!(r.call(&["LLEN", "shared"]).await.unwrap(), int(400));
    let Frame::Array(items) = r.call(&["LRANGE", "shared", "0", "-1"]).await.unwrap() else { panic!() };
    let mut seen: Vec<_> = items.into_iter().map(|f| format!("{f:?}")).collect();
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), 400);
    let mut total = 0;
    for n in &c.nodes {
        let mut d = Client::connect(n).await.unwrap();
        let Frame::Integer(k) = d.call(&["DBSIZE"]).await.unwrap() else { panic!() };
        total += k;
    }
    assert_eq!(total, 401);
}