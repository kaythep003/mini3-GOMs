use clap::Parser;
use cluster::coordinator::{serve, Config};
use tokio::net::TcpListener;

#[derive(Parser, Debug)]
#[command(name = "coordinator", about = "Micro-Redis cluster coordinator")]
struct Args {
    #[arg(long, default_value = "127.0.0.1:7000")]
    listen: String,


    #[arg(long = "node", required = true)]
    nodes: Vec<String>,

    #[arg(long, default_value_t = 100)]
    vnodes: usize,
}

#[tokio::main]
async fn main() -> std::io::Result<()> {
    let args = Args::parse();
    let listener = TcpListener::bind(&args.listen).await?;
    println!(
        "coordinator listening on {} ({} nodes, {} vnodes each)",
        listener.local_addr()?,
        args.nodes.len(),
        args.vnodes
    );
    serve(
        listener,
        Config {
            nodes: args.nodes,
            vnodes: args.vnodes,
        },
    )
        .await
}
