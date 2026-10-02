use clap::Parser;
use tokio::io::{self};
use tokio::net::TcpListener;
use tokio::runtime::Builder;
use walrus::server;

#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

#[derive(Parser)]
#[command(version, about, long_about= None)]
struct Args {
    #[arg(short, long, help = "Sets the port to use for the server.")]
    port: Option<i16>,

    #[arg(
        short,
        long = "read-buffer-size",
        help = "Sets the initial read buffer size for the server in KB."
    )]
    read_buffer_size: Option<u16>,

    #[arg(
        short,
        long = "write-buffer-size",
        help = "Sets the initial write buffer size for the server in KB."
    )]
    write_buffer_size: Option<u16>,

    #[arg(short, long, help = "Sets the number of worker threads used by tokio")]
    threads: Option<usize>,
}

fn main() -> io::Result<()> {
    let args = Args::parse();
    let port = match args.port {
        Some(port) => port,
        // Default port
        None => 6380,
    };
    let read_buffer_size = args.read_buffer_size;
    let write_buffer_size = args.write_buffer_size;
    let threads = args.threads;

    if threads.is_some() {
        let max_available_threads = std::thread::available_parallelism()
            .expect("Failed to determine available parallelism");
        if threads.unwrap() > max_available_threads.get() {
            panic!("Number of threads specified are greater than actual available CPU threads");
        }
    }

    let rt = Builder::new_multi_thread()
        .worker_threads(threads.unwrap_or(1))
        .enable_all()
        .build()
        .unwrap();

    rt.block_on(async {
        let listener = TcpListener::bind(format!("127.0.0.1:{}", port)).await?;

        server::run(listener, port, read_buffer_size, write_buffer_size).await;
        Ok(())
    })
}
