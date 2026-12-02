//! Starts the Spark Connect gRPC server.
use std::net::SocketAddr;
use std::time::Duration;

use clap::Parser;
use log::info;
use spark_connect_datafusion::GRPC_MAX_MESSAGE_LENGTH;
use spark_connect_datafusion::server::SparkConnectServer;
use spark_connect_datafusion::session_manager::{SessionManager, SessionManagerOptions};
use spark_connect_datafusion::spark::connect::spark_connect_service_server::SparkConnectServiceServer;
use tonic::codec::CompressionEncoding;

#[derive(Debug, Parser)]
#[command(
    name = "spark-connect-datafusion",
    about = "A Spark Connect server that runs Spark plans on a local DataFusion session"
)]
struct Args {
    /// The IP address to listen on.
    #[arg(long, env = "SPARK_CONNECT_IP", default_value = "127.0.0.1")]
    ip: String,
    /// The port to listen on (15002 is the Spark Connect default).
    #[arg(long, env = "SPARK_CONNECT_PORT", default_value_t = 15002)]
    port: u16,
    /// The Spark version reported to clients; also selects the Spark configuration defaults.
    #[arg(long, env = "SPARK_VERSION", default_value = spark_connect_datafusion::config::DEFAULT_SPARK_VERSION)]
    spark_version: String,
    /// The number of DataFusion target partitions (0 uses the number of CPU cores).
    #[arg(long, default_value_t = 0)]
    target_partitions: usize,
    /// Idle sessions are removed after this many seconds.
    #[arg(long, default_value_t = 3600)]
    session_timeout_secs: u64,
    /// The number of tokio worker threads (0 uses the number of CPU cores).
    #[arg(long, default_value_t = 0)]
    worker_threads: usize,
}

/// Stack size for tokio worker threads. Deeply nested Spark plans and expressions
/// recurse during planning and can overflow the default 2 MiB stack.
const WORKER_THREAD_STACK_SIZE: usize = 8 * 1024 * 1024;

fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let args = Args::parse();

    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder
        .enable_all()
        .thread_stack_size(WORKER_THREAD_STACK_SIZE);
    if args.worker_threads > 0 {
        builder.worker_threads(args.worker_threads);
    }
    let runtime = builder.build()?;
    runtime.block_on(run(args))
}

async fn run(args: Args) -> Result<(), Box<dyn std::error::Error>> {
    spark_connect_datafusion::config::set_spark_version(args.spark_version.clone());

    let session_manager = SessionManager::new(SessionManagerOptions {
        session_timeout: Duration::from_secs(args.session_timeout_secs),
        target_partitions: args.target_partitions,
        ..Default::default()
    });
    let server = SparkConnectServer::new(session_manager);
    let service = SparkConnectServiceServer::new(server)
        .max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH)
        .accept_compressed(CompressionEncoding::Gzip)
        .accept_compressed(CompressionEncoding::Zstd)
        .send_compressed(CompressionEncoding::Gzip)
        .send_compressed(CompressionEncoding::Zstd);

    let addr: SocketAddr = format!("{}:{}", args.ip, args.port).parse()?;
    info!(
        "Spark Connect server (DataFusion backend, Spark {}) listening on {addr}",
        args.spark_version
    );
    tonic::transport::Server::builder()
        .add_service(service)
        .serve_with_shutdown(addr, async {
            let _ = tokio::signal::ctrl_c().await;
            info!("shutting down");
        })
        .await?;
    Ok(())
}
