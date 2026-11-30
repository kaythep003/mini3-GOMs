use clap::Parser;
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
#[command(name = "router", about = "Micro-Redis cluster router")]
struct Args {

    #[arg(long, default_value = "127.0.0.1:6379")]
    listen: String,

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
