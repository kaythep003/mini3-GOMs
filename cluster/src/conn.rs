use std::io;

use micro_redis::frame::{self, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub struct Conn {
    stream: TcpStream,
    buf: Vec<u8>,
    pos: usize,
    out: Vec<u8>,
}

impl Conn {
    pub fn new(stream: TcpStream) -> Conn {
        let _ = stream.set_nodelay(true);
        Conn {
            stream,
            buf: Vec::with_capacity(4096),
            pos: 0,
            out: Vec::with_capacity(4096),
        }
    }

    pub async fn next(&mut self) -> io::Result<Option<Frame>> {
        loop {
            match frame::parse(&self.buf[self.pos..]) {
                Ok(Some((request, used))) => {
                    self.pos += used;
                    return Ok(Some(request));
                }
                Ok(None) => {
                    self.buf.drain(..self.pos);
                    self.pos = 0;
                    self.flush().await?;
                    if self.stream.read_buf(&mut self.buf).await? == 0 {
                        return Ok(None);
                    }
                }
                Err(e) => {

                    Frame::Error(format!("ERR Protocol error: {e}")).encode(&mut self.out);
                    let _ = self.flush().await;
                    return Ok(None);
                }
            }
        }
    }


    pub fn reply(&mut self, frame: &Frame) {
        frame.encode(&mut self.out);
    }

    async fn flush(&mut self) -> io::Result<()> {
        if !self.out.is_empty() {
            self.stream.write_all(&self.out).await?;
            self.out.clear();
        }
        Ok(())
    }
}

pub fn into_args(frame: Frame) -> Result<Vec<Vec<u8>>, Frame> {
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
