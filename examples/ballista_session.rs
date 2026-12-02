//! Runs the Spark Connect server with sessions that execute their queries on a remote Ballista
//! cluster instead of in this process.
//!
//! Start a Ballista scheduler (listening on port 50050) and at least one executor first, then:
//!
//! ```bash
//! BALLISTA_SCHEDULER=df://localhost:50050 cargo run --example ballista_session -- 15002
//! ```
//!
//! ```python
//! spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
//! spark.sql("SELECT 1").show()
//! ```
//!
//! Spark SQL is still parsed and planned here; Ballista only receives the DataFusion logical plan.
//! The scheduler and executors have to be able to decode that plan, so:
//! - files must be at paths (or object stores) the executors can reach;
//! - functions from `datafusion-spark` or your own UDFs have to be registered on the scheduler
//!   and executors as well, which the stock Ballista binaries do not do;
//! - in-memory data (for example `spark.createDataFrame(...)`) and table functions such as
//!   `range` or `generate_series` do not work on Ballista: their table providers cannot be
//!   sent to the cluster without a custom `LogicalExtensionCodec`.
use std::net::SocketAddr;

use ballista::extension::SessionStateExt;
use datafusion::execution::SessionStateBuilder;
use spark_connect_datafusion::GRPC_MAX_MESSAGE_LENGTH;
use spark_connect_datafusion::server::SparkConnectServer;
use spark_connect_datafusion::session_manager::{SessionManager, SessionManagerOptions};
use spark_connect_datafusion::spark::connect::spark_connect_service_server::SparkConnectServiceServer;

const DEFAULT_SCHEDULER: &str = "df://localhost:50050";

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let port: u16 = std::env::args()
        .nth(1)
        .map(|p| p.parse())
        .transpose()?
        .unwrap_or(15002);
    if let Ok(version) = std::env::var("SPARK_VERSION") {
        spark_connect_datafusion::config::set_spark_version(version);
    }
    let scheduler =
        std::env::var("BALLISTA_SCHEDULER").unwrap_or_else(|_| DEFAULT_SCHEDULER.to_string());
    // `upgrade_for_ballista` wants `http://host:port`; accept the `df://` form Ballista uses too.
    let scheduler_url = match scheduler.strip_prefix("df://") {
        Some(rest) => format!("http://{rest}"),
        None => scheduler,
    };

    let options = SessionManagerOptions::default().with_state_customizer({
        let scheduler_url = scheduler_url.clone();
        move |key, builder| {
            log::info!(
                "creating Ballista session {} for user {}",
                key.session_id,
                key.user_id
            );
            // Swap in Ballista's query planner, which submits each physical plan request to the
            // scheduler. The Spark session extension in the config is kept.
            let state = builder
                .build()
                .upgrade_for_ballista(scheduler_url.clone())?;
            Ok(SessionStateBuilder::new_from_existing(state))
        }
    });

    let server = SparkConnectServer::new(SessionManager::new(options));
    let service =
        SparkConnectServiceServer::new(server).max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
    log::info!("Spark Connect server on {addr}, executing on Ballista at {scheduler_url}");
    tonic::transport::Server::builder()
        .add_service(service)
        .serve_with_shutdown(addr, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
