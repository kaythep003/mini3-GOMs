use micro_redis::frame::Frame;

use crate::ring::Ring;

fn expect_array(frame: Frame) -> Result<Vec<Frame>, String> {
    match frame {
        Frame::Array(items) => Ok(items),
        Frame::Error(e) => Err(e),
        other => Err(format!("unexpected reply: {other:?}")),
    }
}

fn expect_int(frame: Frame) -> Result<i64, String> {
    match frame {
        Frame::Integer(n) => Ok(n),
        Frame::Error(e) => Err(e),
        other => Err(format!("expected an integer, got {other:?}")),
    }
}

fn expect_string(frame: Frame) -> Result<String, String> {
    match frame {
        Frame::Bulk(b) => String::from_utf8(b).map_err(|e| e.to_string()),
        Frame::Error(e) => Err(e),
        other => Err(format!("expected a string, got {other:?}")),
    }
}

/// What a router needs to build the ring.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RingInfo {
    pub epoch: u64,
    pub vnodes: usize,
    pub nodes: Vec<String>,
}

impl RingInfo {
    pub fn to_frame(&self) -> Frame {
        let mut items = vec![
            Frame::Integer(self.epoch as i64),
            Frame::Integer(self.vnodes as i64),
        ];
        items.extend(self.nodes.iter().map(|n| Frame::bulk(n.as_bytes())));
        Frame::Array(items)
    }

    pub fn from_frame(frame: Frame) -> Result<RingInfo, String> {
        let items = expect_array(frame)?;
        if items.len() < 3 {
            return Err("RING reply is too short".into());
        }
        let mut it = items.into_iter();
        let epoch = expect_int(it.next().unwrap())?;
        let vnodes = expect_int(it.next().unwrap())?;
        if epoch < 0 || vnodes < 1 {
            return Err("RING reply has a bad epoch or vnode count".into());
        }
        let nodes = it.map(expect_string).collect::<Result<Vec<_>, _>>()?;
        Ok(RingInfo {
            epoch: epoch as u64,
            vnodes: vnodes as usize,
            nodes,
        })
    }

    pub fn build_ring(&self) -> Result<Ring, String> {
        Ring::new(&self.nodes, self.vnodes)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct NodeStatus {
    pub addr: String,
    /// `None` if the node did not answer.
    pub keys: Option<u64>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusInfo {
    pub epoch: u64,
    pub vnodes: usize,
    /// A one-line description of the change in progress, or "none".
    pub progress: String,
    pub nodes: Vec<NodeStatus>,
}

impl StatusInfo {
    pub fn to_frame(&self) -> Frame {
        let nodes = self
            .nodes
            .iter()
            .map(|n| {
                Frame::Array(vec![
                    Frame::bulk(n.addr.as_bytes()),
                    Frame::Integer(n.keys.map_or(-1, |k| k as i64)),
                ])
            })
            .collect();
        Frame::Array(vec![
            Frame::Integer(self.epoch as i64),
            Frame::Integer(self.vnodes as i64),
            Frame::bulk(self.progress.as_bytes()),
            Frame::Array(nodes),
        ])
    }

    pub fn from_frame(frame: Frame) -> Result<StatusInfo, String> {
        let items = expect_array(frame)?;
        let [epoch, vnodes, progress, nodes] = <[Frame; 4]>::try_from(items)
            .map_err(|_| "STATUS reply has the wrong shape".to_string())?;
        let nodes = expect_array(nodes)?
            .into_iter()
            .map(|n| {
                let [addr, keys] = <[Frame; 2]>::try_from(expect_array(n)?)
                    .map_err(|_| "STATUS node entry has the wrong shape".to_string())?;
                let keys = expect_int(keys)?;
                Ok(NodeStatus {
                    addr: expect_string(addr)?,
                    keys: if keys < 0 { None } else { Some(keys as u64) },
                })
            })
            .collect::<Result<Vec<_>, String>>()?;
        Ok(StatusInfo {
            epoch: expect_int(epoch)?.max(0) as u64,
            vnodes: expect_int(vnodes)?.max(0) as usize,
            progress: expect_string(progress)?,
            nodes,
        })
    }
}

/// The text `cluster-ctl status` prints.
pub fn format_status(s: &StatusInfo) -> String {
    let name_w = s
        .nodes
        .iter()
        .map(|n| n.addr.len())
        .max()
        .unwrap_or(0)
        .max("node".len());
    let cells: Vec<String> = s
        .nodes
        .iter()
        .map(|n| n.keys.map_or("unreachable".to_string(), |k| k.to_string()))
        .collect();
    let total: u64 = s.nodes.iter().filter_map(|n| n.keys).sum();
    let total_cell = total.to_string();
    let keys_w = cells
        .iter()
        .map(|c| c.len())
        .chain([total_cell.len(), "keys".len()])
        .max()
        .unwrap();

    let mut out = String::new();
    out.push_str(&format!("epoch:                {}\n", s.epoch));
    out.push_str(&format!("virtual nodes/node:   {}\n", s.vnodes));
    out.push_str(&format!("change in progress:   {}\n\n", s.progress));
    out.push_str(&format!("{:<name_w$}  {:>keys_w$}\n", "node", "keys"));
    out.push_str(&format!("{}  {}\n", "-".repeat(name_w), "-".repeat(keys_w)));
    for (n, cell) in s.nodes.iter().zip(&cells) {
        out.push_str(&format!("{:<name_w$}  {:>keys_w$}\n", n.addr, cell));
    }
    out.push_str(&format!("{}  {}\n", "-".repeat(name_w), "-".repeat(keys_w)));
    out.push_str(&format!("{:<name_w$}  {:>keys_w$}\n", "total", total_cell));
    let down = s.nodes.iter().filter(|n| n.keys.is_none()).count();
    if down > 0 {
        out.push_str(&format!("\nwarning: {down} node(s) did not answer\n"));
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample() -> StatusInfo {
        StatusInfo {
            epoch: 3,
            vnodes: 100,
            progress: "none".into(),
            nodes: vec![
                NodeStatus { addr: "127.0.0.1:7001".into(), keys: Some(102) },
                NodeStatus { addr: "127.0.0.1:7002".into(), keys: Some(95) },
                NodeStatus { addr: "127.0.0.1:7003".into(), keys: None },
            ],
        }
    }

    #[test]
    fn ring_info_round_trips() {
        let info = RingInfo {
            epoch: 7,
            vnodes: 20,
            nodes: vec!["a:1".into(), "b:2".into()],
        };
        assert_eq!(RingInfo::from_frame(info.to_frame()), Ok(info));
        assert!(RingInfo::from_frame(Frame::Error("ERR nope".into())).is_err());
        assert!(RingInfo::from_frame(Frame::Array(vec![Frame::Integer(1)])).is_err());
    }

    #[test]
    fn status_round_trips() {
        let s = sample();
        assert_eq!(StatusInfo::from_frame(s.to_frame()), Ok(s));
        assert!(StatusInfo::from_frame(Frame::Array(vec![])).is_err());
    }

    #[test]
    fn status_text_is_aligned() {
        let text = format_status(&sample());
        let expected = "\
epoch:                3
virtual nodes/node:   100
change in progress:   none

node                   keys
--------------  -----------
127.0.0.1:7001          102
127.0.0.1:7002           95
127.0.0.1:7003  unreachable
--------------  -----------
total                   197

warning: 1 node(s) did not answer
";
        assert_eq!(text, expected);
    }
}
