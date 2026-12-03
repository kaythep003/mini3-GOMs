//! A minimal RESP client: one connection, one command at a time.

use std::io;

use micro_redis::frame::{self, Frame};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

pub struct Client {
    stream: TcpStream,
    buf: Vec<u8>,
}

impl Client {
    pub async fn connect(addr: &str) -> io::Result<Client> {
        let stream = TcpStream::connect(addr).await?;
        stream.set_nodelay(true)?;
        Ok(Client { stream, buf: Vec::with_capacity(4096) })
    }

    /// Send a command and wait for its reply. An error reply from the server
    /// comes back as `Ok(Frame::Error(..))`; `Err` means the connection failed.
    pub async fn call<A: AsRef<[u8]>>(&mut self, args: &[A]) -> io::Result<Frame> {
        let request = Frame::Array(args.iter().map(|a| Frame::bulk(a.as_ref())).collect());
        self.stream.write_all(&request.to_bytes()).await?;
        loop {
            match frame::parse(&self.buf) {
                Ok(Some((reply, used))) => {
                    self.buf.drain(..used);
                    return Ok(reply);
                }
                Ok(None) => {}
                Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
            }
            if self.stream.read_buf(&mut self.buf).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before the reply",
                ));
            }
        }
    }

    /// Send several commands back to back and then read all the replies, in order.
    /// Much faster than `call` in a loop when there are many small commands.
    pub async fn call_many(&mut self, commands: &[Vec<Vec<u8>>]) -> io::Result<Vec<Frame>> {
        let mut out = Vec::new();
        for args in commands {
            Frame::Array(args.iter().map(|a| Frame::bulk(a.as_slice())).collect()).encode(&mut out);
        }
        self.stream.write_all(&out).await?;
        let mut replies = Vec::with_capacity(commands.len());
        while replies.len() < commands.len() {
            match frame::parse(&self.buf) {
                Ok(Some((reply, used))) => {
                    self.buf.drain(..used);
                    replies.push(reply);
                    continue;
                }
                Ok(None) => {}
                Err(e) => return Err(io::Error::new(io::ErrorKind::InvalidData, e.to_string())),
            }
            if self.stream.read_buf(&mut self.buf).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "connection closed before all replies",
                ));
            }
        }
        Ok(replies)
    }
}