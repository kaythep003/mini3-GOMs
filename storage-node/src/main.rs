use clap::Parser;
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
#[command(name = "storage_node")]
struct Args {

    #[arg(short, long, default_value_t = 6379)]
    port: u16,
    #[arg(long, default_value = "127.0.0.1")]
    bind: String,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind(("127.0.0.1", args.port)).await?;
    println!("The node is currently listening on {}", listener.local_addr()?);
    micro_redis::serve(listener).await
}