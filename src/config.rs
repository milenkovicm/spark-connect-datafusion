use std::collections::HashMap;
use std::sync::Arc;

use crate::resolver::config::{DefaultTimestampType, ResolverConfig};

use crate::error::{SparkError, SparkResult};
use crate::spark::config::{
    SPARK_CONFIG_V3_5, SPARK_CONFIG_V4_0, SPARK_CONFIG_V4_1, SPARK_CONFIG_V4_2, SPARK_CONFIG_V4_3,
    SparkConfigKey,
};
use crate::spark::connect;

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd)]
pub struct ConfigKeyValue {
    pub key: String,
    pub value: Option<String>,
}

impl From<connect::KeyValue> for ConfigKeyValue {
    fn from(kv: connect::KeyValue) -> Self {
        Self {
            key: kv.key,
            value: kv.value,
        }
    }
}

impl From<ConfigKeyValue> for connect::KeyValue {
    fn from(kv: ConfigKeyValue) -> Self {
        Self {
            key: kv.key,
            value: kv.value,
        }
    }
}

pub(crate) struct SparkRuntimeConfig {
    entries:
        &'static phf::Map<&'static str, &'static crate::spark::config::SparkConfigEntry<'static>>,
    config: HashMap<String, String>,
}

impl SparkRuntimeConfig {
    pub(crate) fn try_new() -> SparkResult<Self> {
        let version = spark_version();
        let mut parts = version.split('.');
        let entries = match (parts.next(), parts.next()) {
            // Use the Spark 3.5 configuration to provide best-effort support
            // for all 3.x versions.
            (Some("3"), _) => &SPARK_CONFIG_V3_5,
            (Some("4"), Some("0")) => &SPARK_CONFIG_V4_0,
            (Some("4"), Some("1")) => &SPARK_CONFIG_V4_1,
            (Some("4"), Some("2")) => &SPARK_CONFIG_V4_2,
            (Some("4"), Some("3")) => &SPARK_CONFIG_V4_3,
            _ => {
                return Err(SparkError::invalid(format!(
                    "unsupported Spark version: {version}"
                )));
            }
        };
        Ok(Self {
            entries,
            config: HashMap::new(),
        })
    }

    fn validate_removed_key(&self, key: &str, value: &str) -> SparkResult<()> {
        if let Some(entry) = self.entries.get(key)
            && entry.removed.is_some()
            && entry.default_value != Some(value)
        {
            return Err(SparkError::invalid(format!(
                "configuration has been removed: {key}"
            )));
        }
        Ok(())
    }

    fn get_by_key(&self, key: &str) -> Option<&str> {
        // TODO: Spark allows variable substitution via Java system properties, environment variables,
        //   or other configuration values. This is not supported here.
        if let Some(value) = self.config.get(key) {
            return Some(value.as_str());
        }
        let entry = self.entries.get(key);
        for alt in entry.map(|x| x.alternatives).unwrap_or(&[]) {
            if let Some(value) = self.config.get(*alt) {
                return Some(value.as_str());
            }
        }
        None
    }

    pub(crate) fn get(&self, key: &str) -> SparkResult<Option<&str>> {
        if let Some(value) = self.get_by_key(key) {
            return Ok(Some(value));
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get(fallback);
        }
        if let Some(entry) = entry {
            return Ok(entry.default_value);
        }
        Err(SparkError::invalid(format!(
            "configuration not found: {key}"
        )))
    }

    pub(crate) fn get_option(&self, key: &str) -> Option<&str> {
        if let Some(value) = self.get_by_key(key) {
            return Some(value);
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get_option(fallback);
        }
        entry.and_then(|x| x.default_value)
    }

    pub(crate) fn get_with_default<'a>(
        &'a self,
        key: &'a str,
        default: Option<&'a str>,
    ) -> Option<&'a str> {
        if let Some(value) = self.get_by_key(key) {
            return Some(value);
        }
        let entry = self.entries.get(key);
        if let Some(fallback) = entry.and_then(|x| x.fallback) {
            return self.get_with_default(fallback, default);
        }
        default
    }

    pub(crate) fn set(&mut self, key: String, value: String) -> SparkResult<()> {
        // TODO: Investigate how spark.wap.branch and spark.wap.id should reach
        // Iceberg write planning for validation at the format boundary.
        self.validate_removed_key(key.as_str(), value.as_str())?;
        // Spark limits this setting to Int32; this server accepts positive Int64 counts,
        // matching its partitioning hints. Plan conversion checks the usize limit.
        if key == SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS {
            let partitions = value.trim().parse::<i64>().map_err(|_| {
                SparkError::invalid(
                    "spark.sql.shuffle.partitions must be a positive 64-bit integer",
                )
            })?;
            if partitions <= 0 {
                return Err(SparkError::invalid(
                    "spark.sql.shuffle.partitions must be positive",
                ));
            }
        }
        // Spark rejects a value that is not a boolean instead of storing it. The check belongs here
        // rather than at the point of use, so that a rejected value leaves both the session
        // configuration and the mirrored DataFusion Parquet option as they were.
        if key == SparkConfigKey::SPARK_SQL_PARQUET_BINARY_AS_STRING
            && value.trim().to_lowercase().parse::<bool>().is_err()
        {
            return Err(SparkError::invalid(format!(
                "[INVALID_CONF_VALUE.TYPE_MISMATCH] The value '{value}' in the config \"{key}\" \
                is invalid. It should be a/an 'boolean' value. SQLSTATE: 22022"
            )));
        }
        self.config.insert(key, value);
        Ok(())
    }

    pub(crate) fn unset(&mut self, key: &str) -> SparkResult<()> {
        self.config.remove(key);
        Ok(())
    }

    pub(crate) fn get_all(&self, prefix: Option<&str>) -> SparkResult<Vec<ConfigKeyValue>> {
        let iter: Box<dyn Iterator<Item = _>> = match prefix {
            None => Box::new(self.config.iter()),
            Some(prefix) => Box::new(
                self.config
                    .iter()
                    .filter(move |(k, _)| k.starts_with(prefix)),
            ),
        };
        Ok(iter
            .map(|(k, v)| ConfigKeyValue {
                key: k.to_string(),
                value: Some(v.to_string()),
            })
            .collect())
    }

    pub(crate) fn is_modifiable(&self, key: &str) -> bool {
        self.entries
            .get(key)
            .map(|entry| !entry.is_static && entry.removed.is_none())
            .unwrap_or(false)
    }

    fn get_warning(&self, key: &str) -> Option<&str> {
        self.entries
            .get(key)
            .and_then(|entry| entry.deprecated.as_ref())
            .map(|x| x.comment)
    }

    pub(crate) fn get_warnings(&self, kv: &[ConfigKeyValue]) -> Vec<String> {
        kv.iter()
            .flat_map(|x| self.get_warning(x.key.as_str()))
            .map(|x| x.to_string())
            .collect()
    }

    pub(crate) fn get_warnings_by_keys(&self, keys: &[String]) -> Vec<String> {
        keys.iter()
            .flat_map(|x| self.get_warning(x.as_str()))
            .map(|x| x.to_string())
            .collect()
    }
}

static SPARK_VERSION: std::sync::OnceLock<String> = std::sync::OnceLock::new();

/// The default Spark version whose configuration entries are exposed to clients.
pub const DEFAULT_SPARK_VERSION: &str = "4.1.0";

/// Sets the Spark version reported to clients (and used to select configuration entries).
pub fn set_spark_version(version: String) {
    let _ = SPARK_VERSION.set(version);
}

pub(crate) fn spark_version() -> &'static str {
    SPARK_VERSION
        .get()
        .map(|x| x.as_str())
        .unwrap_or(DEFAULT_SPARK_VERSION)
}

// We must use `get_option` when extracting values from `SparkRuntimeConfig`
// since not all configuration keys are supported in all versions of Spark.

impl TryFrom<&SparkRuntimeConfig> for ResolverConfig {
    type Error = SparkError;

    fn try_from(config: &SparkRuntimeConfig) -> SparkResult<Self> {
        let mut output = ResolverConfig::default();
        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_SHUFFLE_PARTITIONS) {
            let partitions = value.trim().parse::<i64>().map_err(|_| {
                SparkError::invalid(
                    "spark.sql.shuffle.partitions must be a positive 64-bit integer",
                )
            })?;
            if partitions <= 0 {
                return Err(SparkError::invalid(
                    "spark.sql.shuffle.partitions must be positive",
                ));
            }
            output.shuffle_partitions = usize::try_from(partitions).map_err(|_| {
                SparkError::invalid("spark.sql.shuffle.partitions exceeds the platform limit")
            })?;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE)
            .map(|x| x.to_string())
        {
            output.session_timezone = Arc::from(value);
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_EXECUTION_ARROW_USE_LARGE_VAR_TYPES)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.arrow_use_large_var_types = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_SOURCES_DEFAULT)
            .map(|x| x.to_string())
        {
            output.default_table_file_format = value;
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_WAREHOUSE_DIR) {
            output.default_warehouse_directory = value.to_string();
        }

        if let Some(value) = config.get_option(SparkConfigKey::SPARK_SQL_TIMESTAMP_TYPE) {
            let value = value.to_uppercase().trim().to_string();
            if value == "TIMESTAMP_NTZ" {
                output.default_timestamp_type = DefaultTimestampType::TimestampNtz;
            } else if value.is_empty() || value == "TIMESTAMP_LTZ" {
                output.default_timestamp_type = DefaultTimestampType::TimestampLtz;
            } else {
                return Err(SparkError::invalid(format!(
                    "invalid timestamp type: {value}"
                )));
            }
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_ANSI_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.ansi_mode = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_CROSS_JOIN_ENABLED)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.cross_join_enabled = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_GROUP_BY_ALIASES)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.group_by_aliases = value;
        }
        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_GROUP_BY_ORDINAL)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.group_by_ordinal = value;
        }
        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_ORDER_BY_ORDINAL)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.order_by_ordinal = value;
        }
        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_CASE_SENSITIVE)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.case_sensitive = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_PIVOT_MAX_VALUES)
            .map(|x| x.trim().parse::<usize>())
            .transpose()?
        {
            output.pivot_max_values = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_LEGACY_ALLOW_PARAMETERLESS_COUNT)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.legacy_allow_parameterless_count = value;
        }

        if let Some(value) = config
            .get_option(SparkConfigKey::SPARK_SQL_LEGACY_SIZE_OF_NULL)
            .map(|x| x.trim().to_lowercase().parse::<bool>())
            .transpose()?
        {
            output.legacy_size_of_null = value;
        }

        Ok(output)
    }
}
