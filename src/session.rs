use std::collections::{BTreeSet, HashMap};
use std::fmt::Debug;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::common::utils::datetime::get_system_timezone;
use crate::resolver::ResolverConfig;

use crate::config::{ConfigKeyValue, SparkRuntimeConfig};
use crate::error::{SparkError, SparkResult};
use crate::executor::Executor;
use crate::spark::config::SparkConfigKey;

#[derive(Debug, Clone)]
pub(crate) struct SparkSessionOptions {
    pub execution_heartbeat_interval: Duration,
    /// The server's `parquet.binary_as_string` option, which applies while
    /// `spark.sql.parquet.binaryAsString` is not set in the session.
    pub parquet_binary_as_string: bool,
}

/// A Spark session extension to the DataFusion [`SessionContext`].
///
/// [`SessionContext`]: datafusion::prelude::SessionContext
pub(crate) struct SparkSession {
    server_session_id: String,
    session_id: String,
    user_id: String,
    options: SparkSessionOptions,
    state: Mutex<SparkSessionState>,
}

impl Debug for SparkSession {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SparkSession")
            .field("server_session_id", &self.server_session_id)
            .field("session_id", &self.session_id)
            .field("user_id", &self.user_id)
            .field("options", &self.options)
            .finish()
    }
}

impl SparkSession {
    pub(crate) fn try_new(
        server_session_id: String,
        session_id: String,
        user_id: String,
        options: SparkSessionOptions,
    ) -> SparkResult<Self> {
        let extension = Self {
            server_session_id,
            session_id,
            user_id,
            options,
            state: Mutex::new(SparkSessionState::try_new()?),
        };
        extension.set_config(vec![ConfigKeyValue {
            key: SparkConfigKey::SPARK_SQL_SESSION_TIME_ZONE.to_string(),
            value: Some(get_system_timezone()?),
        }])?;
        Ok(extension)
    }

    pub(crate) fn server_session_id(&self) -> &str {
        &self.server_session_id
    }

    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }

    #[expect(dead_code)]
    pub(crate) fn user_id(&self) -> &str {
        &self.user_id
    }

    pub(crate) fn options(&self) -> &SparkSessionOptions {
        &self.options
    }

    pub(crate) fn plan_config(&self) -> SparkResult<Arc<ResolverConfig>> {
        let state = self.state.lock()?;
        let config = ResolverConfig::try_from(&state.config)?;
        Ok(Arc::new(config))
    }

    pub(crate) fn get_config(&self, keys: Vec<String>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        keys.into_iter()
            .map(|key| {
                let value = state.config.get(&key)?.map(|v| v.to_string());
                Ok(ConfigKeyValue { key, value })
            })
            .collect::<SparkResult<Vec<_>>>()
    }

    pub(crate) fn get_config_option(&self, keys: Vec<String>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        let kv = keys
            .into_iter()
            .map(|key| {
                let value = state.config.get_option(&key).map(|x| x.to_string());
                ConfigKeyValue { key, value }
            })
            .collect();
        Ok(kv)
    }

    pub(crate) fn get_config_with_default(
        &self,
        kv: Vec<ConfigKeyValue>,
    ) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        let kv = kv
            .into_iter()
            .map(|ConfigKeyValue { key, value }| {
                let value = state
                    .config
                    .get_with_default(&key, value.as_deref())
                    .map(|x| x.to_string());
                ConfigKeyValue { key, value }
            })
            .collect();
        Ok(kv)
    }

    /// Returns the value set in the session, ignoring the default of the configuration entry.
    pub(crate) fn get_config_if_set(&self, key: &str) -> SparkResult<Option<String>> {
        let state = self.state.lock()?;
        Ok(state
            .config
            .get_with_default(key, None)
            .map(|x| x.to_string()))
    }

    pub(crate) fn set_config(&self, kv: Vec<ConfigKeyValue>) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        for ConfigKeyValue { key, value } in kv {
            if let Some(value) = value {
                state.config.set(key, value)?;
            } else {
                return Err(SparkError::invalid(format!(
                    "value is required for configuration: {key}"
                )));
            }
        }
        Ok(())
    }

    pub(crate) fn unset_config(&self, keys: Vec<String>) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        for key in keys {
            state.config.unset(&key)?
        }
        Ok(())
    }

    pub(crate) fn get_all_config(&self, prefix: Option<&str>) -> SparkResult<Vec<ConfigKeyValue>> {
        let state = self.state.lock()?;
        state.config.get_all(prefix)
    }

    pub(crate) fn add_native_config_key(&self, key: String) -> SparkResult<()> {
        self.state.lock()?.native_config_keys.insert(key);
        Ok(())
    }

    pub(crate) fn remove_native_config_key(&self, key: &str) -> SparkResult<()> {
        self.state.lock()?.native_config_keys.remove(key);
        Ok(())
    }

    pub(crate) fn native_config_keys(&self) -> SparkResult<Vec<String>> {
        Ok(self
            .state
            .lock()?
            .native_config_keys
            .iter()
            .cloned()
            .collect())
    }

    pub(crate) fn get_config_warnings(&self, kv: &[ConfigKeyValue]) -> SparkResult<Vec<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_warnings(kv))
    }

    pub(crate) fn get_config_warnings_by_keys(&self, keys: &[String]) -> SparkResult<Vec<String>> {
        let state = self.state.lock()?;
        Ok(state.config.get_warnings_by_keys(keys))
    }

    pub(crate) fn is_config_modifiable(&self, key: &str) -> SparkResult<bool> {
        let state = self.state.lock()?;
        Ok(state.config.is_modifiable(key))
    }

    pub(crate) fn add_executor(&self, executor: Executor) -> SparkResult<()> {
        let mut state = self.state.lock()?;
        let id = executor.metadata.operation_id.clone();
        state.executors.insert(id, Arc::new(executor));
        Ok(())
    }

    pub(crate) fn get_executor(&self, id: &str) -> SparkResult<Option<Arc<Executor>>> {
        let state = self.state.lock()?;
        Ok(state.executors.get(id).cloned())
    }

    pub(crate) fn remove_executor(&self, id: &str) -> SparkResult<Option<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        Ok(state
            .executors
            .remove_entry(id)
            .map(|(_, executor)| executor))
    }

    pub(crate) fn remove_all_executors(&self) -> SparkResult<Vec<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        let mut out = Vec::new();
        for (_, executor) in state.executors.drain() {
            out.push(executor);
        }
        Ok(out)
    }

    pub(crate) fn remove_executors_by_tag(&self, tag: &str) -> SparkResult<Vec<Arc<Executor>>> {
        let mut state = self.state.lock()?;
        let tag = tag.to_string();
        let mut ids = Vec::new();
        let mut removed = Vec::new();
        for (key, executor) in &state.executors {
            if executor.metadata.tags.contains(&tag) {
                ids.push(key.clone());
            }
        }
        for key in ids.iter() {
            if let Some(executor) = state.executors.remove(key) {
                removed.push(executor);
            }
        }
        Ok(removed)
    }
}

struct SparkSessionState {
    config: SparkRuntimeConfig,
    native_config_keys: BTreeSet<String>,
    executors: HashMap<String, Arc<Executor>>,
}

impl SparkSessionState {
    fn try_new() -> SparkResult<Self> {
        Ok(Self {
            config: SparkRuntimeConfig::try_new()?,
            native_config_keys: BTreeSet::new(),
            executors: HashMap::new(),
        })
    }
}
