use clap::Parser;
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
#[command(name = "router", about = "Micro-Redis cluster router")]
struct Args {
    /// Address for clients to connect to (speaks RESP2, like redis-cli expects)
    #[arg(long, default_value = "127.0.0.1:6379")]
    listen: String,

    /// The coordinator to ask for the ring
    #[arg(long, default_value = "127.0.0.1:7000")]
    coordinator: String,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind(&args.listen).await?;
    println!(
        "router listening on {} (coordinator {})",
        listener.local_addr()?,
        args.coordinator
    );
    cluster::router::serve(listener, args.coordinator).await
}
