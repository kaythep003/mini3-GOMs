use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, MutexGuard};

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Value {
    Str(Vec<u8>),
    List(VecDeque<Vec<u8>>),
}


#[derive(Debug, PartialEq, Eq)]
pub struct WrongType;


#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum End {
    Left,
    Right,
}


#[derive(Clone, Default)]
pub struct Db {
    data: Arc<Mutex<HashMap<Vec<u8>, Value>>>,
}

impl Db {
    pub fn new() -> Db {
        Db::default()
    }

    fn lock(&self) -> MutexGuard<'_, HashMap<Vec<u8>, Value>> {
        self.data.lock().unwrap()
    }

    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.lock().get(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    /// SET replaces whatever the key held, even a list (as real Redis does).
    pub fn set(&self, key: Vec<u8>, value: Vec<u8>) {
        self.lock().insert(key, Value::Str(value));
    }


    pub fn exists(&self, keys: &[Vec<u8>]) -> i64 {
        let data = self.lock();
        keys.iter().filter(|k| data.contains_key(k.as_slice())).count() as i64
    }

    pub fn push(&self, key: Vec<u8>, values: Vec<Vec<u8>>, end: End) -> Result<i64, WrongType> {
        let mut data = self.lock();
        let entry = data
            .entry(key)
            .or_insert_with(|| Value::List(VecDeque::new()));
        match entry {
            Value::List(list) => {
                for v in values {
                    match end {
                        End::Left => list.push_front(v),
                        End::Right => list.push_back(v),
                    }
                }
                Ok(list.len() as i64)
            }
            Value::Str(_) => Err(WrongType),
        }
    }


    pub fn lrange(&self, key: &[u8], start: i64, stop: i64) -> Result<Vec<Vec<u8>>, WrongType> {
        let data = self.lock();
        let list = match data.get(key) {
            None => return Ok(Vec::new()),
            Some(Value::List(list)) => list,
            Some(Value::Str(_)) => return Err(WrongType),
        };
        let len = list.len() as i64;
        let mut start = if start < 0 { start + len } else { start };
        let mut stop = if stop < 0 { stop + len } else { stop };
        if start < 0 {
            start = 0;
        }
        if stop >= len {
            stop = len - 1;
        }
        if start > stop || start >= len {
            return Ok(Vec::new());
        }
        Ok(list
            .range(start as usize..=stop as usize)
            .cloned()
            .collect())
    }

    pub fn llen(&self, key: &[u8]) -> Result<i64, WrongType> {
        match self.lock().get(key) {
            None => Ok(0),
            Some(Value::List(list)) => Ok(list.len() as i64),
            Some(Value::Str(_)) => Err(WrongType),
        }
    }


    pub fn len(&self) -> usize {
        self.lock().len()
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn v(s: &str) -> Vec<u8> {
        s.as_bytes().to_vec()
    }

    fn vs(items: &[&str]) -> Vec<Vec<u8>> {
        items.iter().map(|s| v(s)).collect()
    }

    #[test]
    fn lpush_inserts_one_by_one_and_rpush_appends() {
        let db = Db::new();
        assert_eq!(db.push(v("l"), vs(&["1", "2", "3"]), End::Left), Ok(3));
        assert_eq!(db.lrange(b"l", 0, -1), Ok(vs(&["3", "2", "1"])));
        assert_eq!(db.push(v("l"), vs(&["x", "y"]), End::Right), Ok(5));
        assert_eq!(db.lrange(b"l", 0, -1), Ok(vs(&["3", "2", "1", "x", "y"])));
        assert_eq!(db.llen(b"l"), Ok(5));
    }

    #[test]
    fn lrange_indices_follow_redis() {
        let db = Db::new();
        db.push(v("l"), vs(&["a", "b", "c", "d", "e"]), End::Right).unwrap();
        let all = vs(&["a", "b", "c", "d", "e"]);
        assert_eq!(db.lrange(b"l", 0, -1), Ok(all.clone()));
        assert_eq!(db.lrange(b"l", -100, 100), Ok(all));
        assert_eq!(db.lrange(b"l", 1, 2), Ok(vs(&["b", "c"])));
        assert_eq!(db.lrange(b"l", -2, -1), Ok(vs(&["d", "e"])));
        assert_eq!(db.lrange(b"l", 0, 0), Ok(vs(&["a"])));
        assert_eq!(db.lrange(b"l", -1, -1), Ok(vs(&["e"])));
        assert_eq!(db.lrange(b"l", 3, 1), Ok(vec![]));
        assert_eq!(db.lrange(b"l", 5, 10), Ok(vec![]));
        assert_eq!(db.lrange(b"l", 2, -4), Ok(vec![]));
        assert_eq!(db.lrange(b"missing", 0, -1), Ok(vec![]));
    }

    #[test]
    fn wrong_types_and_overwrite() {
        let db = Db::new();
        db.set(v("s"), v("x"));
        assert_eq!(db.push(v("s"), vs(&["a"]), End::Left), Err(WrongType));
        assert_eq!(db.lrange(b"s", 0, -1), Err(WrongType));
        assert_eq!(db.llen(b"s"), Err(WrongType));
        db.push(v("l"), vs(&["a"]), End::Left).unwrap();
        assert_eq!(db.get(b"l"), Err(WrongType));
        db.set(v("l"), v("str")); // SET overwrites a list
        assert_eq!(db.get(b"l"), Ok(Some(v("str"))));
        assert_eq!(db.llen(b"missing"), Ok(0));
    }

    #[test]
    fn exists_counts_repeats_and_len_counts_keys() {
        let db = Db::new();
        db.set(v("a"), v("1"));
        db.push(v("b"), vs(&["x"]), End::Right).unwrap();
        assert_eq!(db.exists(&vs(&["a", "a", "b", "zzz"])), 3);
        assert_eq!(db.len(), 2);
        assert!(!db.is_empty());
    }
}
