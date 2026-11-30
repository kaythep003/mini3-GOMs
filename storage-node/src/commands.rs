use crate::db::{Db, End, Refusal, Store, Value, WrongType};
use crate::frame::Frame;

const WRONGTYPE: &str = "WRONGTYPE Operation against a key holding the wrong kind of value";
const NOT_AN_INTEGER: &str = "ERR value is not an integer or out of range";

fn arity_err(name: &str) -> Frame {
    Frame::Error(format!(
        "ERR wrong number of arguments for '{}' command",
        name.to_ascii_lowercase()
    ))
}

fn parse_i64(raw: &[u8]) -> Option<i64> {
    std::str::from_utf8(raw).ok()?.parse().ok()
}

fn refusal(r: Refusal) -> Frame {
    match r {
        Refusal::Moved(epoch) => Frame::Error(format!("MOVED {epoch}")),
        Refusal::TryAgain => Frame::error("TRYAGAIN the key is being moved"),
    }
}
fn run<T>(
    db: &Db,
    keys: &[Vec<u8>],
    write: bool,
    op: impl FnOnce(&mut Store) -> Result<T, WrongType>,
    ok: impl FnOnce(T) -> Frame,
) -> Frame {
    match db.fenced(keys, write, op) {
        Err(r) => refusal(r),
        Ok(result) => result.map_or_else(|WrongType| Frame::error(WRONGTYPE), ok),
    }
}

fn parse_u64(raw: &[u8]) -> Option<u64> {
    std::str::from_utf8(raw).ok()?.parse().ok()
}

fn strings(raw: &[Vec<u8>]) -> Result<Vec<String>, Frame> {
    raw.iter()
        .map(|a| String::from_utf8(a.clone()).map_err(|_| Frame::error("ERR names must be UTF-8")))
        .collect()
}

pub fn parse_command(frame: Frame) -> Result<Vec<Vec<u8>>, Frame> {
    const BAD: &str = "ERR Protocol error: expected array of bulk strings";
    match frame {
        Frame::Array(items) if !items.is_empty() => items
            .into_iter()
            .map(|f| match f {
                Frame::Bulk(b) => Ok(b),
                _ => Err(Frame::error(BAD)),
            })
            .collect(),
        _ => Err(Frame::error(BAD)),
    }
}

pub fn execute(args: Vec<Vec<u8>>, db: &Db) -> Frame {
    let name = String::from_utf8_lossy(&args[0]).to_ascii_uppercase();
    let args = &args[1..];

    match name.as_str() {
        "PING" => match args.len() {
            0 => Frame::simple("PONG"),
            1 => Frame::Bulk(args[0].clone()),
            _ => arity_err(&name),
        },
        
        "SELECT" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            match parse_i64(&args[0]) {
                None => Frame::error(NOT_AN_INTEGER),
                Some(0) => Frame::simple("OK"),
                Some(_) => Frame::error("ERR DB index is out of range"),
            }
        }

        "GET" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            run(db, &args[..1], false, |s| s.get(&args[0]), |v| v.map_or(Frame::Null, Frame::Bulk))
        }

        "SET" => match args.len() {
            2 => match db.fenced(&args[..1], true, |s| s.set(args[0].clone(), args[1].clone())) {
                Ok(()) => Frame::simple("OK"),
                Err(r) => refusal(r),
            },
            n if n > 2 => Frame::error("ERR syntax error"),
            _ => arity_err(&name),
        },

        "EXISTS" => {
            if args.is_empty() {
                return arity_err(&name);
            }
            match db.fenced(args, false, |s| s.exists(args)) {
                Ok(n) => Frame::Integer(n),
                Err(r) => refusal(r),
            }
        }

        "LPUSH" | "RPUSH" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            let end = if name == "LPUSH" { End::Left } else { End::Right };
            run(
                db,
                &args[..1],
                true,
                |s| s.push(args[0].clone(), args[1..].to_vec(), end),
                Frame::Integer,
            )
        }

        "LRANGE" => {
            if args.len() != 3 {
                return arity_err(&name);
            }
            let (Some(start), Some(stop)) = (parse_i64(&args[1]), parse_i64(&args[2])) else {
                return Frame::error(NOT_AN_INTEGER);
            };
            run(db, &args[..1], false, |s| s.lrange(&args[0], start, stop), |items| {
                Frame::Array(items.into_iter().map(Frame::Bulk).collect())
            })
        }

        "LLEN" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            run(db, &args[..1], false, |s| s.llen(&args[0]), Frame::Integer)
        }

        "DBSIZE" => {
            if !args.is_empty() {
                return arity_err(&name);
            }
            Frame::Integer(db.len() as i64)
        }
        

        "XEPOCH" if args.is_empty() => Frame::Integer(db.epoch() as i64),
        
        "XRING" => {
            if args.len() < 4 {
                return arity_err(&name);
            }
            let (Some(epoch), Some(vnodes)) = (parse_u64(&args[0]), parse_u64(&args[2])) else {
                return Frame::error(NOT_AN_INTEGER);
            };
            let (me, nodes) = match (strings(&args[1..2]), strings(&args[3..])) {
                (Ok(me), Ok(nodes)) => (me, nodes),
                (Err(e), _) | (_, Err(e)) => return e,
            };
            match db.install_ring(epoch, me[0].clone(), vnodes as usize, &nodes) {
                Ok(()) => Frame::simple("OK"),
                Err(e) => Frame::Error(format!("ERR {e}")),
            }
        }
        
        "XFREEZE" => {
            if args.len() < 3 {
                return arity_err(&name);
            }
            let (Some(epoch), Some(vnodes)) = (parse_u64(&args[0]), parse_u64(&args[1])) else {
                return Frame::error(NOT_AN_INTEGER);
            };
            let nodes = match strings(&args[2..]) {
                Ok(nodes) => nodes,
                Err(e) => return e,
            };
            match db.freeze(epoch, vnodes as usize, &nodes) {
                Ok(()) => Frame::simple("OK"),
                Err(e) => Frame::Error(format!("ERR {e}")),
            }
        }

        "XUNFREEZE" if args.is_empty() => {
            db.unfreeze();
            Frame::simple("OK")
        }
        
        "XDUMP" if args.is_empty() => match db.dump_frozen() {
            Err(e) => Frame::Error(format!("ERR {e}")),
            Ok(entries) => Frame::Array(
                entries
                    .into_iter()
                    .map(|(key, value)| {
                        let (kind, items) = match value {
                            Value::Str(s) => ("s", vec![Frame::Bulk(s)]),
                            Value::List(l) => ("l", l.into_iter().map(Frame::Bulk).collect()),
                        };
                        Frame::Array(vec![Frame::Bulk(key), Frame::bulk(kind), Frame::Array(items)])
                    })
                    .collect(),
            ),
        },
        
        "XLOAD" => {
            if args.len() < 3 {
                return arity_err(&name);
            }
            let value = match (args[1].as_slice(), args.len()) {
                (b"s", 3) => Value::Str(args[2].clone()),
                (b"l", _) => Value::List(args[2..].iter().cloned().collect()),
                _ => return Frame::error("ERR XLOAD kind must be 's' with one value or 'l'"),
            };
            db.load(args[0].clone(), value);
            Frame::simple("OK")
        }

        "XDROP" if args.is_empty() => Frame::Integer(db.drop_unowned() as i64),

        "XFLUSH" if args.is_empty() => Frame::Integer(db.flush() as i64),

        _ => Frame::Error(format!(
            "ERR unknown command '{}'",
            name.to_ascii_lowercase()
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn run(db: &Db, args: &[&str]) -> Frame {
        let frame = Frame::Array(args.iter().map(|a| Frame::bulk(a.as_bytes())).collect());
        match parse_command(frame) {
            Ok(args) => execute(args, db),
            Err(e) => e,
        }
    }

    fn is_error(f: &Frame, prefix: &str) -> bool {
        matches!(f, Frame::Error(e) if e.starts_with(prefix))
    }

    #[test]
    fn ping_select_and_case_insensitivity() {
        let db = Db::new();
        assert_eq!(run(&db, &["pInG"]), Frame::simple("PONG"));
        assert_eq!(run(&db, &["PING", "hi"]), Frame::bulk("hi"));
        assert_eq!(run(&db, &["SELECT", "0"]), Frame::simple("OK"));
        assert!(is_error(&run(&db, &["SELECT", "1"]), "ERR DB index is out of range"));
        assert!(is_error(&run(&db, &["SELECT", "x"]), "ERR value is not an integer"));
    }

    #[test]
    fn strings_and_lists() {
        let db = Db::new();
        assert_eq!(run(&db, &["GET", "k"]), Frame::Null);
        assert_eq!(run(&db, &["SET", "k", "v"]), Frame::simple("OK"));
        assert_eq!(run(&db, &["GET", "k"]), Frame::bulk("v"));
        assert_eq!(run(&db, &["RPUSH", "l", "a", "b"]), Frame::Integer(2));
        assert_eq!(run(&db, &["LPUSH", "l", "z"]), Frame::Integer(3));
        assert_eq!(run(&db, &["LLEN", "l"]), Frame::Integer(3));
        assert_eq!(
            run(&db, &["LRANGE", "l", "0", "-1"]),
            Frame::Array(vec![Frame::bulk("z"), Frame::bulk("a"), Frame::bulk("b")])
        );
        assert_eq!(run(&db, &["EXISTS", "l", "nope", "l"]), Frame::Integer(2));
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(2));
    }

    #[test]
    fn coordinator_commands_fence_dump_and_load() {
        let db = Db::new();
        let two = ["a:1", "b:2"];
        let mut ring = vec!["XRING", "1", "a:1", "50"];
        ring.extend(two);
        assert_eq!(run(&db, &ring), Frame::simple("OK"));
        assert_eq!(run(&db, &["XEPOCH"]), Frame::Integer(1));
        
        let r = crate::ring::Ring::new(&two.map(String::from), 50).unwrap();
        let mine = (0..100).map(|i| format!("k{i}")).find(|k| r.owner(k.as_bytes()) == "a:1").unwrap();
        let theirs = (0..100).map(|i| format!("k{i}")).find(|k| r.owner(k.as_bytes()) == "b:2").unwrap();
        assert_eq!(run(&db, &["SET", &mine, "v"]), Frame::simple("OK"));
        assert!(is_error(&run(&db, &["GET", &theirs]), "MOVED 1"));
        assert!(is_error(&run(&db, &["EXISTS", &mine, &theirs]), "MOVED 1"));

   
        assert_eq!(run(&db, &["XFREEZE", "2", "50", "b:2"]), Frame::simple("OK"));
        assert!(is_error(&run(&db, &["SET", &mine, "w"]), "TRYAGAIN"));
        assert_eq!(run(&db, &["GET", &mine]), Frame::bulk("v"));
        run(&db, &["XUNFREEZE"]);
        assert_eq!(run(&db, &["SET", &mine, "w"]), Frame::simple("OK"));
        run(&db, &["RPUSH", "list-key-that-may-not-be-mine", "x"]);

        assert_eq!(run(&db, &["XLOAD", "n", "s", "1"]), Frame::simple("OK"));
        assert_eq!(run(&db, &["XLOAD", "n", "l", "a", "b"]), Frame::simple("OK"));
        assert!(is_error(&run(&db, &["XLOAD", "n", "s", "1", "2"]), "ERR XLOAD"));
        let before = db.len() as i64;
        assert_eq!(run(&db, &["XFLUSH"]), Frame::Integer(before));
        assert_eq!(run(&db, &["DBSIZE"]), Frame::Integer(0));
    }

    #[test]
    fn errors() {
        let db = Db::new();
        assert!(is_error(&run(&db, &["GET"]), "ERR wrong number of arguments for 'get'"));
        assert!(is_error(&run(&db, &["SET", "k", "v", "EX", "10"]), "ERR syntax error"));
        assert!(is_error(&run(&db, &["BLPOP", "l", "0"]), "ERR unknown command 'blpop'"));
        assert!(is_error(&run(&db, &["SADD", "s", "a"]), "ERR unknown command 'sadd'"));
        assert!(is_error(&run(&db, &["LRANGE", "l", "0", "x"]), "ERR value is not an integer"));
        assert!(is_error(&run(&db, &["LRANGE", "l", "0"]), "ERR wrong number of arguments"));
        run(&db, &["SET", "s", "v"]);
        assert!(is_error(&run(&db, &["RPUSH", "s", "a"]), "WRONGTYPE"));
        assert!(is_error(&run(&db, &["LLEN", "s"]), "WRONGTYPE"));
        assert!(is_error(&run(&db, &["LRANGE", "s", "0", "-1"]), "WRONGTYPE"));
        assert!(is_error(&parse_command(Frame::Array(vec![])).unwrap_err(), "ERR Protocol"));
    }
}
