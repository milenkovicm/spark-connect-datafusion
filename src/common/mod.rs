//! Shared utilities: Spark display formatting, JSON schema types and error mapping.
pub mod arrow_schema;
pub mod display;
pub mod error;
pub mod error_cause;
pub mod formatter;
pub mod items;
pub mod java_float;
pub mod json_data_type;
#[cfg(test)]
pub mod tests;
pub mod utils;
