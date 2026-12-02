//! Runs the Spark Connect server with a customized DataFusion session state.
//!
//! ```bash
//! SPARK_VERSION=4.3.0 cargo run --example custom_session -- 15002
//! ```
//!
//! ```python
//! spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
//! spark.sql("SELECT add_one(41)").show()              # custom UDF
//! spark.conf.get("spark.sql.session.timeZone")         # everything else works as usual
//! ```
use std::net::SocketAddr;
use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, Int64Array};
use datafusion::arrow::datatypes::DataType;
use datafusion::execution::memory_pool::FairSpillPool;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::logical_expr::{ColumnarValue, ScalarUDF, Volatility, create_udf};
use spark_connect_datafusion::GRPC_MAX_MESSAGE_LENGTH;
use spark_connect_datafusion::server::SparkConnectServer;
use spark_connect_datafusion::session_manager::{SessionManager, SessionManagerOptions};
use spark_connect_datafusion::spark::connect::spark_connect_service_server::SparkConnectServiceServer;

/// `add_one(bigint) -> bigint`
fn add_one() -> ScalarUDF {
    create_udf(
        "add_one",
        vec![DataType::Int64],
        DataType::Int64,
        Volatility::Immutable,
        Arc::new(|args: &[ColumnarValue]| {
            let arrays = ColumnarValue::values_to_arrays(args)?;
            let input = datafusion::common::cast::as_int64_array(&arrays[0])?;
            let out: Int64Array = input.iter().map(|v| v.map(|v| v + 1)).collect();
            Ok(ColumnarValue::Array(Arc::new(out) as ArrayRef))
        }),
    )
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();
    let port: u16 = std::env::args()
        .nth(1)
        .map(|p| p.parse())
        .transpose()?
        .unwrap_or(15002);
    // Report the Spark version of your clients (it also selects the Spark config defaults).
    if let Ok(version) = std::env::var("SPARK_VERSION") {
        spark_connect_datafusion::config::set_spark_version(version);
    }

    // One runtime shared by all sessions: a single 2 GiB memory budget for the whole server.
    // Object stores registered here (`runtime.register_object_store(...)`) are shared too.
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(Arc::new(FairSpillPool::new(2 * 1024 * 1024 * 1024)))
        .build_arc()?;

    let options =
        SessionManagerOptions::default().with_state_customizer(move |key, mut builder| {
            log::info!(
                "creating session {} for user {}",
                key.session_id,
                key.user_id
            );
            // Add a UDF next to the DataFusion and datafusion-spark functions.
            builder
                .scalar_functions()
                .get_or_insert_default()
                .push(Arc::new(add_one()));
            // Tweak DataFusion options without replacing the config (it carries the Spark session).
            if let Some(config) = builder.config() {
                config
                    .options_mut()
                    .set("datafusion.execution.batch_size", "4096")?;
            }
            Ok(builder.with_runtime_env(Arc::clone(&runtime)))
        });

    let server = SparkConnectServer::new(SessionManager::new(options));
    let service =
        SparkConnectServiceServer::new(server).max_decoding_message_size(GRPC_MAX_MESSAGE_LENGTH);
    let addr: SocketAddr = format!("127.0.0.1:{port}").parse()?;
    log::info!("Spark Connect server with custom sessions listening on {addr}");
    tonic::transport::Server::builder()
        .add_service(service)
        .serve_with_shutdown(addr, async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}
