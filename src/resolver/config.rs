//! Resolver configuration derived from the Spark session configuration.
use std::sync::Arc;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd)]
pub enum DefaultTimestampType {
    TimestampLtz,
    TimestampNtz,
}

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ResolverConfig {
    pub session_timezone: Arc<str>,
    pub default_timestamp_type: DefaultTimestampType,
    pub arrow_use_large_var_types: bool,
    pub default_table_file_format: String,
    pub default_warehouse_directory: String,
    pub ansi_mode: bool,
    pub legacy_size_of_null: bool,
    pub cross_join_enabled: bool,
    pub case_sensitive: bool,
    pub group_by_aliases: bool,
    pub group_by_ordinal: bool,
    pub order_by_ordinal: bool,
    pub pivot_max_values: usize,
    pub shuffle_partitions: usize,
    pub legacy_allow_parameterless_count: bool,
}

impl Default for ResolverConfig {
    fn default() -> Self {
        Self {
            session_timezone: Arc::from("UTC"),
            default_timestamp_type: DefaultTimestampType::TimestampLtz,
            arrow_use_large_var_types: false,
            default_table_file_format: "PARQUET".to_string(),
            default_warehouse_directory: "spark-warehouse".to_string(),
            ansi_mode: true,
            legacy_size_of_null: true,
            cross_join_enabled: true,
            case_sensitive: false,
            group_by_aliases: true,
            group_by_ordinal: true,
            order_by_ordinal: true,
            pivot_max_values: 10000,
            shuffle_partitions: 200,
            legacy_allow_parameterless_count: false,
        }
    }
}
