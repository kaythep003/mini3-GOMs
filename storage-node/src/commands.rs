use crate::db::{Db, End, WrongType};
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

fn reply<T>(result: Result<T, WrongType>, ok: impl FnOnce(T) -> Frame) -> Frame {
    result.map_or_else(|WrongType| Frame::error(WRONGTYPE), ok)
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

        // As in Redis Cluster, only database 0 exists.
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
            reply(db.get(&args[0]), |v| v.map_or(Frame::Null, Frame::Bulk))
        }

        "SET" => match args.len() {
            2 => {
                db.set(args[0].clone(), args[1].clone());
                Frame::simple("OK")
            }
            // Real SET takes options (EX, NX, ...); we don't.
            n if n > 2 => Frame::error("ERR syntax error"),
            _ => arity_err(&name),
        },

        "EXISTS" => {
            if args.is_empty() {
                return arity_err(&name);
            }
            Frame::Integer(db.exists(args))
        }

        "LPUSH" | "RPUSH" => {
            if args.len() < 2 {
                return arity_err(&name);
            }
            let end = if name == "LPUSH" { End::Left } else { End::Right };
            reply(db.push(args[0].clone(), args[1..].to_vec(), end), Frame::Integer)
        }

        "LRANGE" => {
            if args.len() != 3 {
                return arity_err(&name);
            }
            let (Some(start), Some(stop)) = (parse_i64(&args[1]), parse_i64(&args[2])) else {
                return Frame::error(NOT_AN_INTEGER);
            };
            reply(db.lrange(&args[0], start, stop), |items| {
                Frame::Array(items.into_iter().map(Frame::Bulk).collect())
            })
        }

        "LLEN" => {
            if args.len() != 1 {
                return arity_err(&name);
            }
            reply(db.llen(&args[0]), Frame::Integer)
        }

        "DBSIZE" => {
            if !args.is_empty() {
                return arity_err(&name);
            }
            Frame::Integer(db.len() as i64)
        }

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
