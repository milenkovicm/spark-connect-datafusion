//! A standalone Spark Connect server backed by a local DataFusion session.
//!
//! The request flow is:
//! Spark Connect protobuf -> [`spec`] (intermediate representation, see [`proto`]) ->
//! [`resolver`] (DataFusion `LogicalPlan`) -> local DataFusion execution ([`executor`]).
//!
//! Parts of this crate are derived from third-party Apache-2.0 code; see the `NOTICE` file.

pub mod common;
pub mod config;
mod debug;
pub mod error;
mod executor;
pub mod proto;
pub mod resolver;
mod schema;
pub mod server;
mod service;
mod session;
pub mod session_manager;
pub mod spec;
pub mod sql;

pub use error::{SparkError, SparkResult};

pub mod spark {
    #[expect(clippy::all, clippy::allow_attributes)]
    pub mod connect {
        tonic::include_proto!("spark.connect");
        tonic::include_proto!("spark.connect.serde");

        pub const FILE_DESCRIPTOR_SET: &[u8] =
            tonic::include_file_descriptor_set!("spark_connect_descriptor");
    }

    #[expect(clippy::doc_markdown)]
    pub mod config {
        include!(concat!(env!("OUT_DIR"), "/spark_config.rs"));
    }
}

/// The maximum size of an inbound gRPC message (128 MiB), the default of the reference Spark Connect server.
pub const GRPC_MAX_MESSAGE_LENGTH: usize = 128 * 1024 * 1024;
