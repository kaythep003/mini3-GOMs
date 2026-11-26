use std::io;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;

use crate::commands::{execute, parse_command};
use crate::db::Db;
use crate::frame::{self, Frame};

pub async fn handle(mut stream: TcpStream, db: Db) -> io::Result<()> {
    let mut buf: Vec<u8> = Vec::with_capacity(4096);
    let mut out: Vec<u8> = Vec::with_capacity(4096);

    loop {
        let mut pos = 0;
        let mut close = false;
        loop {
            match frame::parse(&buf[pos..]) {
                Ok(Some((request, used))) => {
                    pos += used;
                    let reply = match parse_command(request) {
                        Ok(args) => execute(args, &db),
                        Err(e) => e,
                    };
                    reply.encode(&mut out);
                }
                Ok(None) => break,
                Err(e) => {
                    Frame::Error(format!("ERR Protocol error: {e}")).encode(&mut out);
                    close = true;
                    break;
                }
            }
        }
        buf.drain(..pos);

        if !out.is_empty() {
            stream.write_all(&out).await?;
            out.clear();
        }
        if close {
            return Ok(());
        }

        if stream.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
    }
}
