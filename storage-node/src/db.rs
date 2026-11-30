use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use crate::ring::Ring;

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

#[derive(Default)]
pub struct Store {
    data: HashMap<Vec<u8>, Value>,
}

impl Store {
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>, WrongType> {
        match self.data.get(key) {
            None => Ok(None),
            Some(Value::Str(s)) => Ok(Some(s.clone())),
            Some(Value::List(_)) => Err(WrongType),
        }
    }

    pub fn set(&mut self, key: Vec<u8>, value: Vec<u8>) {
        self.data.insert(key, Value::Str(value));
    }

    pub fn exists(&self, keys: &[Vec<u8>]) -> i64 {
        keys.iter().filter(|k| self.data.contains_key(k.as_slice())).count() as i64
    }

    pub fn push(&mut self, key: Vec<u8>, values: Vec<Vec<u8>>, end: End) -> Result<i64, WrongType> {
        let entry = self
            .data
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
        let list = match self.data.get(key) {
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
        Ok(list.range(start as usize..=stop as usize).cloned().collect())
    }

    pub fn llen(&self, key: &[u8]) -> Result<i64, WrongType> {
        match self.data.get(key) {
            None => Ok(0),
            Some(Value::List(list)) => Ok(list.len() as i64),
            Some(Value::Str(_)) => Err(WrongType),
        }
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }
}


#[derive(Debug, PartialEq, Eq)]
pub enum Refusal {
    Moved(u64),
    TryAgain,
}

struct Ownership {
    me: String,
    ring: Ring,
}

#[derive(Default)]
struct Fence {
    epoch: u64,
    own: Option<Ownership>,
    pending: Option<(u64, Ring)>,
}

impl Fence {
    fn check(&self, keys: &[Vec<u8>], write: bool) -> Result<(), Refusal> {
        let Some(own) = &self.own else { return Ok(()) };
        if keys.iter().any(|k| own.ring.owner(k) != own.me) {
            return Err(Refusal::Moved(self.epoch));
        }
        if write {
            if let Some((_, next)) = &self.pending {
                if keys.iter().any(|k| next.owner(k) != own.me) {
                    return Err(Refusal::TryAgain);
                }
            }
        }
        Ok(())
    }
}

#[derive(Default)]
struct Inner {
    store: Store,
    fence: Fence,
}

#[derive(Clone, Default)]
pub struct Db {
    inner: Arc<Mutex<Inner>>,
}

impl Db {
    pub fn new() -> Db {
        Db::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, Inner> {
        self.inner.lock().unwrap()
    }

    pub fn fenced<R>(
        &self,
        keys: &[Vec<u8>],
        write: bool,
        op: impl FnOnce(&mut Store) -> R,
    ) -> Result<R, Refusal> {
        let mut inner = self.lock();
        inner.fence.check(keys, write)?;
        Ok(op(&mut inner.store))
    }

    pub fn len(&self) -> usize {
        self.lock().store.len()
    }

    pub fn epoch(&self) -> u64 {
        self.lock().fence.epoch
    }

    pub fn install_ring(
        &self,
        epoch: u64,
        me: String,
        vnodes: usize,
        nodes: &[String],
    ) -> Result<(), String> {
        let ring = Ring::new(nodes, vnodes)?;
        let mut inner = self.lock();
        if epoch < inner.fence.epoch {
            return Err(format!("stale epoch {epoch} (this node is at {})", inner.fence.epoch));
        }
        inner.fence.epoch = epoch;
        inner.fence.own = Some(Ownership { me, ring });
        if matches!(&inner.fence.pending, Some((e, _)) if *e <= epoch) {
            inner.fence.pending = None;
        }
        Ok(())
    }

    pub fn freeze(&self, epoch: u64, vnodes: usize, nodes: &[String]) -> Result<(), String> {
        let ring = Ring::new(nodes, vnodes)?;
        let mut inner = self.lock();
        if inner.fence.own.is_none() {
            return Err("no ring installed yet".into());
        }
        if epoch <= inner.fence.epoch {
            return Err(format!("epoch {epoch} is not newer than {}", inner.fence.epoch));
        }
        inner.fence.pending = Some((epoch, ring));
        Ok(())
    }

    pub fn unfreeze(&self) {
        self.lock().fence.pending = None;
    }

    pub fn dump_frozen(&self) -> Result<Vec<(Vec<u8>, Value)>, String> {
        let inner = self.lock();
        let (Some(own), Some((_, next))) = (&inner.fence.own, &inner.fence.pending) else {
            return Err("nothing is frozen".into());
        };
        Ok(inner
            .store
            .data
            .iter()
            .filter(|(k, _)| own.ring.owner(k) == own.me && next.owner(k) != own.me)
            .map(|(k, v)| (k.clone(), v.clone()))
            .collect())
    }

    pub fn load(&self, key: Vec<u8>, value: Value) {
        self.lock().store.data.insert(key, value);
    }

    pub fn drop_unowned(&self) -> usize {
        let mut inner = self.lock();
        let Inner { store, fence } = &mut *inner;
        let Some(own) = &fence.own else { return 0 };
        let before = store.data.len();
        store.data.retain(|k, _| own.ring.owner(k) == own.me);
        before - store.data.len()
    }

    pub fn flush(&self) -> usize {
        let mut inner = self.lock();
        let n = inner.store.data.len();
        inner.store.data.clear();
        n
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

    fn names(items: &[&str]) -> Vec<String> {
        items.iter().map(|s| s.to_string()).collect()
    }

    #[test]
    fn lpush_inserts_one_by_one_and_rpush_appends() {
        let mut db = Store::default();
        assert_eq!(db.push(v("l"), vs(&["1", "2", "3"]), End::Left), Ok(3));
        assert_eq!(db.lrange(b"l", 0, -1), Ok(vs(&["3", "2", "1"])));
        assert_eq!(db.push(v("l"), vs(&["x", "y"]), End::Right), Ok(5));
        assert_eq!(db.lrange(b"l", 0, -1), Ok(vs(&["3", "2", "1", "x", "y"])));
        assert_eq!(db.llen(b"l"), Ok(5));
    }

    #[test]
    fn lrange_indices_follow_redis() {
        let mut db = Store::default();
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
        let mut db = Store::default();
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
        let mut db = Store::default();
        db.set(v("a"), v("1"));
        db.push(v("b"), vs(&["x"]), End::Right).unwrap();
        assert_eq!(db.exists(&vs(&["a", "a", "b", "zzz"])), 3);
        assert_eq!(db.len(), 2);
    }

    fn split(nodes: &[String]) -> (Vec<Vec<u8>>, Vec<Vec<u8>>) {
        let ring = Ring::new(nodes, 50).unwrap();
        let (mut mine, mut theirs) = (vec![], vec![]);
        for i in 0..200 {
            let k = v(&format!("k{i}"));
            if ring.owner(&k) == nodes[0] {
                mine.push(k)
            } else {
                theirs.push(k)
            }
        }
        (mine, theirs)
    }

    #[test]
    fn without_a_ring_every_key_is_accepted() {
        let db = Db::new();
        assert_eq!(db.fenced(&[v("x")], true, |s| s.set(v("x"), v("1"))), Ok(()));
        assert_eq!(db.epoch(), 0);
    }

    #[test]
    fn keys_owned_by_others_are_refused_with_the_epoch() {
        let nodes = names(&["a:1", "b:2"]);
        let (mine, theirs) = split(&nodes);
        let db = Db::new();
        db.install_ring(4, "a:1".into(), 50, &nodes).unwrap();
        assert_eq!(db.epoch(), 4);
        assert!(db.fenced(&mine[..1], true, |s| s.set(mine[0].clone(), v("1"))).is_ok());
        assert_eq!(
            db.fenced(&theirs[..1], false, |s| s.get(&theirs[0])),
            Err(Refusal::Moved(4))
        );
        let mixed = vec![mine[0].clone(), theirs[0].clone()];
        assert_eq!(db.fenced(&mixed, false, |s| s.exists(&mixed)), Err(Refusal::Moved(4)));
        assert!(db.install_ring(3, "a:1".into(), 50, &nodes).is_err());
        assert!(db.install_ring(4, "a:1".into(), 50, &nodes).is_ok());
    }

    #[test]
    fn freeze_blocks_writes_but_not_reads_of_moving_keys_then_the_flip_moves_them() {
        let two = names(&["a:1", "b:2"]);
        let three = names(&["a:1", "b:2", "c:3"]);
        let db = Db::new();
        db.install_ring(1, "a:1".into(), 50, &two).unwrap();
        let now = Ring::new(&two, 50).unwrap();
        let next = Ring::new(&three, 50).unwrap();
        let mut stay = vec![];
        let mut go = vec![];
        for i in 0..400 {
            let k = v(&format!("k{i}"));
            if now.owner(&k) != "a:1" {
                continue;
            }
            if next.owner(&k) == "a:1" { stay.push(k) } else { go.push(k) }
        }
        assert!(!stay.is_empty() && !go.is_empty());
        for k in stay.iter().chain(&go) {
            db.fenced(&[k.clone()], true, |s| s.set(k.clone(), v("old"))).unwrap();
        }

        db.freeze(2, 50, &three).unwrap();
        let (s0, g0) = (&stay[0], &go[0]);
        assert!(db.fenced(&[s0.clone()], true, |s| s.set(s0.clone(), v("new"))).is_ok());
        assert_eq!(db.fenced(&[g0.clone()], true, |s| s.set(g0.clone(), v("x"))), Err(Refusal::TryAgain));
        assert_eq!(db.fenced(&[g0.clone()], false, |s| s.get(g0)), Ok(Ok(Some(v("old")))));

        let dumped = db.dump_frozen().unwrap();
        assert_eq!(dumped.len(), go.len());
        assert!(dumped.iter().all(|(k, _)| go.contains(k)));

        db.install_ring(2, "a:1".into(), 50, &three).unwrap();
        assert_eq!(db.fenced(&[g0.clone()], false, |s| s.get(g0)), Err(Refusal::Moved(2)));
        assert!(db.fenced(&[s0.clone()], true, |s| s.set(s0.clone(), v("again"))).is_ok());
        assert_eq!(db.drop_unowned(), go.len());
        assert_eq!(db.len(), stay.len());
    }

    #[test]
    fn freeze_needs_a_ring_and_a_newer_epoch_and_unfreeze_undoes_it() {
        let two = names(&["a:1", "b:2"]);
        let db = Db::new();
        assert!(db.freeze(2, 50, &two).is_err());
        db.install_ring(1, "a:1".into(), 50, &two).unwrap();
        assert!(db.freeze(1, 50, &two).is_err());
        assert!(db.dump_frozen().is_err());
        db.freeze(2, 50, &names(&["b:2"])).unwrap(); // everything of a:1's moves
        let k = v("anything");
        let owned_by_a = Ring::new(&two, 50).unwrap().owner(&k) == "a:1";
        db.unfreeze();
        if owned_by_a {
            assert!(db.fenced(&[k.clone()], true, |s| s.set(k.clone(), v("1"))).is_ok());
        }
        assert!(db.dump_frozen().is_err());
    }

    #[test]
    fn a_removed_node_owns_nothing_and_flush_empties_it() {
        let db = Db::new();
        db.load(v("a"), Value::Str(v("1")));
        db.install_ring(5, "gone:9".into(), 50, &names(&["a:1", "b:2"])).unwrap();
        assert_eq!(db.fenced(&[v("a")], false, |s| s.get(b"a")), Err(Refusal::Moved(5)));
        assert_eq!(db.drop_unowned(), 1);
        db.load(v("z"), Value::Str(v("1")));
        assert_eq!(db.flush(), 1);
        assert_eq!(db.len(), 0);
    }
}
