use std::net::SocketAddr;
use std::time::Duration;

use micro_redis::frame::{parse, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

async fn start() -> std::net::SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(micro_redis::serve(listener));
    addr
}

async fn connect(addr: SocketAddr) -> TcpStream {
    TcpStream::connect(addr).await.unwrap()
}

fn encode(parts: &[&str]) -> Vec<u8> {
    Frame::Array(parts.iter().map(|p| Frame::bulk(p.as_bytes())).collect()).to_bytes()
}


async fn recv(s: &mut TcpStream) -> Frame {
    tokio::time::timeout(Duration::from_secs(5), async {
        let mut buf = Vec::new();
        loop {
            if let Some((f, _)) = parse(&buf).unwrap() {
                return f;
            }
            let n = s.read_buf(&mut buf).await.unwrap();
            assert!(n > 0, "server closed the connection");
        }
    })
        .await
        .expect("timed out waiting for a reply")
}

async fn call(s: &mut TcpStream, parts: &[&str]) -> Frame {
    s.write_all(&encode(parts)).await.unwrap();
    recv(s).await
}

fn int(n: i64) -> Frame {
    Frame::Integer(n)
}

fn bulks(items: &[&str]) -> Frame {
    Frame::Array(items.iter().map(|i| Frame::bulk(i.as_bytes())).collect())
}

fn wrongtype() -> Frame {
    Frame::error("WRONGTYPE Operation against a key holding the wrong kind of value")
}

#[tokio::test]
async fn ping_set_get_exists_dbsize() {
    let mut c = connect(start().await).await;
    assert_eq!(call(&mut c, &["PING"]).await, Frame::simple("PONG"));
    assert_eq!(call(&mut c, &["PING", "hi"]).await, Frame::bulk("hi"));
    assert_eq!(call(&mut c, &["GET", "k"]).await, Frame::Null);
    assert_eq!(call(&mut c, &["SET", "k", "v"]).await, Frame::simple("OK"));
    assert_eq!(call(&mut c, &["GET", "k"]).await, Frame::bulk("v"));
    assert_eq!(call(&mut c, &["EXISTS", "k", "k", "nope"]).await, int(2));
    assert_eq!(call(&mut c, &["DBSIZE"]).await, int(1));
}

#[tokio::test]
async fn only_database_zero_exists() {
    let mut c = connect(start().await).await;
    assert_eq!(call(&mut c, &["SELECT", "0"]).await, Frame::simple("OK"));
    assert_eq!(
        call(&mut c, &["SELECT", "1"]).await,
        Frame::error("ERR DB index is out of range")
    );
    assert_eq!(
        call(&mut c, &["SELECT", "x"]).await,
        Frame::error("ERR value is not an integer or out of range")
    );
    assert_eq!(call(&mut c, &["SELECT", "0"]).await, Frame::simple("OK"));
}

#[tokio::test]
async fn lists_lrange_llen_and_wrongtype() {
    let mut c = connect(start().await).await;
    assert_eq!(call(&mut c, &["RPUSH", "l", "a", "b"]).await, int(2));
    assert_eq!(call(&mut c, &["LPUSH", "l", "x", "y"]).await, int(4)); // y x a b
    assert_eq!(call(&mut c, &["LLEN", "l"]).await, int(4));
    assert_eq!(call(&mut c, &["LRANGE", "l", "0", "-1"]).await, bulks(&["y", "x", "a", "b"]));
    assert_eq!(call(&mut c, &["LRANGE", "l", "1", "2"]).await, bulks(&["x", "a"]));
    assert_eq!(call(&mut c, &["LRANGE", "l", "-2", "-1"]).await, bulks(&["a", "b"]));
    assert_eq!(call(&mut c, &["LRANGE", "l", "10", "20"]).await, bulks(&[]));
    assert_eq!(call(&mut c, &["LRANGE", "missing", "0", "-1"]).await, bulks(&[]));
    assert_eq!(call(&mut c, &["LLEN", "missing"]).await, int(0));

    assert_eq!(call(&mut c, &["GET", "l"]).await, wrongtype());
    call(&mut c, &["SET", "s", "1"]).await;
    assert_eq!(call(&mut c, &["LPUSH", "s", "a"]).await, wrongtype());
    assert_eq!(call(&mut c, &["LLEN", "s"]).await, wrongtype());
    assert_eq!(call(&mut c, &["LRANGE", "s", "0", "-1"]).await, wrongtype());
    assert_eq!(call(&mut c, &["SET", "l", "str"]).await, Frame::simple("OK"));
    assert_eq!(call(&mut c, &["GET", "l"]).await, Frame::bulk("str"));
}

#[tokio::test]
async fn removed_commands_are_unknown_and_errors_are_reported() {
    let mut c = connect(start().await).await;
    for cmd in [&["BLPOP", "l", "0"][..], &["SADD", "s", "a"][..], &["INCR", "n"][..]] {
        let reply = call(&mut c, cmd).await;
        assert!(
            matches!(&reply, Frame::Error(e) if e.starts_with("ERR unknown command")),
            "{cmd:?} -> {reply:?}"
        );
    }
    assert_eq!(
        call(&mut c, &["GET"]).await,
        Frame::error("ERR wrong number of arguments for 'get' command")
    );
    assert_eq!(
        call(&mut c, &["LRANGE", "l", "0", "x"]).await,
        Frame::error("ERR value is not an integer or out of range")
    );
    assert_eq!(call(&mut c, &["PING"]).await, Frame::simple("PONG"));
}

#[tokio::test]
async fn partial_writes_are_buffered() {
    let mut c = connect(start().await).await;
    for chunk in encode(&["PING"]).chunks(3) {
        c.write_all(chunk).await.unwrap();
        c.flush().await.unwrap();
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(recv(&mut c).await, Frame::simple("PONG"));
}

#[tokio::test]
async fn pipelined_requests_are_answered_in_order() {
    let mut c = connect(start().await).await;
    let mut batch = Vec::new();
    for cmd in [
        &["SET", "a", "1"][..],
        &["GET", "a"][..],
        &["RPUSH", "l", "x"][..],
        &["LLEN", "l"][..],
        &["PING"][..],
    ] {
        batch.extend(encode(cmd));
    }
    c.write_all(&batch).await.unwrap(); // five requests, one write
    let expected = b"+OK\r\n$1\r\n1\r\n:1\r\n:1\r\n+PONG\r\n";
    let mut got = vec![0u8; expected.len()];
    tokio::time::timeout(Duration::from_secs(5), c.read_exact(&mut got))
        .await
        .expect("timed out")
        .unwrap();
    assert_eq!(String::from_utf8_lossy(&got), String::from_utf8_lossy(expected));
}

#[tokio::test]
async fn malformed_input_gets_an_error_and_a_close() {
    let mut c = connect(start().await).await;
    c.write_all(b"?garbage\r\n").await.unwrap();
    let reply = recv(&mut c).await;
    assert!(matches!(reply, Frame::Error(e) if e.starts_with("ERR Protocol error")));
    let mut rest = Vec::new();
    let n = tokio::time::timeout(Duration::from_secs(5), c.read_to_end(&mut rest))
        .await
        .expect("server did not close")
        .unwrap();
    assert_eq!(n, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_pushes_lose_nothing() {
    const CLIENTS: usize = 8;
    const PER_CLIENT: usize = 100;
    let addr = start().await;

    let mut tasks = Vec::new();
    for client in 0..CLIENTS {
        tasks.push(tokio::spawn(async move {
            let mut c = connect(addr).await;
            for i in 0..PER_CLIENT {
                let v = format!("c{client}-{i}");
                assert!(matches!(call(&mut c, &["RPUSH", "q", v.as_str()]).await, Frame::Integer(_)));
            }
        }));
    }
    for t in tasks {
        t.await.unwrap();
    }

    let mut c = connect(addr).await;
    assert_eq!(call(&mut c, &["LLEN", "q"]).await, int((CLIENTS * PER_CLIENT) as i64));
    let Frame::Array(items) = call(&mut c, &["LRANGE", "q", "0", "-1"]).await else {
        panic!("expected an array");
    };
    let mut seen: Vec<String> = items
        .into_iter()
        .map(|f| match f {
            Frame::Bulk(b) => String::from_utf8(b).unwrap(),
            other => panic!("unexpected {other:?}"),
        })
        .collect();
    seen.sort();
    seen.dedup();
    assert_eq!(seen.len(), CLIENTS * PER_CLIENT); 
}



