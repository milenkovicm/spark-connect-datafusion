//! Manages Spark sessions, each backed by its own local DataFusion [`SessionContext`].
//!
//! Sessions are kept in a map guarded by a mutex, plus a background task that removes
//! idle sessions.
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use datafusion::execution::SessionStateBuilder;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::prelude::{SessionConfig, SessionContext};
use datafusion_spark::SessionStateBuilderSpark;
use log::info;

use crate::common::utils::datetime::datafusion_time_zone;
use crate::error::{InvalidHandle, SparkError, SparkResult};
use crate::session::{SparkSession, SparkSessionOptions};

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct SessionKey {
    pub user_id: String,
    pub session_id: String,
}

/// Customizes the DataFusion session state of every new Spark session.
///
/// The builder passed in is already configured with everything the server relies on: the
/// `SparkSession` config extension, the Spark default catalog and schema, the session time zone,
/// DataFusion's default features and the `datafusion-spark` function library. The customizer can
/// add to it (runtime environment, object stores, catalogs, UDFs, optimizer rules, config options)
/// and returns the builder that is then built into the session's [`SessionContext`].
///
/// It is called once per Spark session, so state registered here is not shared between sessions
/// unless the customizer shares it explicitly (for example by cloning an `Arc<RuntimeEnv>`).
///
/// Do not replace the session config with one that lacks the `SparkSession` extension, and keep
/// `sql_parser.enable_ident_normalization` disabled; the server depends on both.
pub type SessionStateCustomizer =
    Arc<dyn Fn(&SessionKey, SessionStateBuilder) -> SparkResult<SessionStateBuilder> + Send + Sync>;

#[derive(Clone)]
pub struct SessionManagerOptions {
    /// Sessions idle for longer than this are removed.
    pub session_timeout: Duration,
    /// The interval of heartbeat responses for long-running executions.
    pub execution_heartbeat_interval: Duration,
    /// The number of target partitions for DataFusion (0 means the number of CPU cores).
    pub target_partitions: usize,
    /// An optional hook that customizes the session state of every new session.
    pub customize_state: Option<SessionStateCustomizer>,
}

impl std::fmt::Debug for SessionManagerOptions {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionManagerOptions")
            .field("session_timeout", &self.session_timeout)
            .field(
                "execution_heartbeat_interval",
                &self.execution_heartbeat_interval,
            )
            .field("target_partitions", &self.target_partitions)
            .field("customize_state", &self.customize_state.is_some())
            .finish()
    }
}

impl Default for SessionManagerOptions {
    fn default() -> Self {
        Self {
            session_timeout: Duration::from_secs(3600),
            execution_heartbeat_interval: Duration::from_secs(30),
            target_partitions: 0,
            customize_state: None,
        }
    }
}

impl SessionManagerOptions {
    /// Sets the hook that customizes the session state of every new session.
    pub fn with_state_customizer<F>(mut self, customizer: F) -> Self
    where
        F: Fn(&SessionKey, SessionStateBuilder) -> SparkResult<SessionStateBuilder>
            + Send
            + Sync
            + 'static,
    {
        self.customize_state = Some(Arc::new(customizer));
        self
    }
}

struct SessionEntry {
    context: SessionContext,
    last_active: Instant,
}

#[derive(Clone)]
pub struct SessionManager {
    options: SessionManagerOptions,
    sessions: Arc<Mutex<HashMap<SessionKey, SessionEntry>>>,
}

impl std::fmt::Debug for SessionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SessionManager")
            .field("options", &self.options)
            .finish()
    }
}

impl SessionManager {
    pub fn new(options: SessionManagerOptions) -> Self {
        let manager = Self {
            options,
            sessions: Arc::new(Mutex::new(HashMap::new())),
        };
        manager.start_cleanup_task();
        manager
    }

    fn start_cleanup_task(&self) {
        let sessions = Arc::downgrade(&self.sessions);
        let timeout = self.options.session_timeout;
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(60).min(timeout));
            loop {
                interval.tick().await;
                let Some(sessions) = sessions.upgrade() else {
                    break;
                };
                if let Ok(mut sessions) = sessions.lock() {
                    let before = sessions.len();
                    sessions.retain(|_, entry| entry.last_active.elapsed() < timeout);
                    let removed = before - sessions.len();
                    if removed > 0 {
                        info!("removed {removed} idle session(s)");
                    }
                }
            }
        });
    }

    pub async fn get_or_create_session_context(
        &self,
        session_id: String,
        user_id: String,
    ) -> SparkResult<SessionContext> {
        let key = SessionKey {
            user_id: user_id.clone(),
            session_id: session_id.clone(),
        };
        let mut sessions = self.sessions.lock()?;
        if let Some(entry) = sessions.get_mut(&key) {
            entry.last_active = Instant::now();
            return Ok(entry.context.clone());
        }
        let context = self.create_session_context(&key)?;
        sessions.insert(
            key,
            SessionEntry {
                context: context.clone(),
                last_active: Instant::now(),
            },
        );
        Ok(context)
    }

    /// Removes the session and returns its server-side session ID.
    pub async fn delete_session(&self, session_id: String, user_id: String) -> SparkResult<String> {
        let key = SessionKey {
            user_id,
            session_id: session_id.clone(),
        };
        let entry = self.sessions.lock()?.remove(&key);
        match entry {
            Some(entry) => Ok(entry
                .context
                .extension::<SparkSession>()?
                .server_session_id()
                .to_string()),
            None => Err(SparkError::InvalidHandle(
                session_id,
                InvalidHandle::SessionNotFound,
            )),
        }
    }

    fn create_session_context(&self, key: &SessionKey) -> SparkResult<SessionContext> {
        let spark = Arc::new(SparkSession::try_new(
            uuid::Uuid::new_v4().to_string(),
            key.session_id.clone(),
            key.user_id.clone(),
            SparkSessionOptions {
                execution_heartbeat_interval: self.options.execution_heartbeat_interval,
                parquet_binary_as_string: false,
            },
        )?);
        let timezone = datafusion_time_zone(&spark.plan_config()?.session_timezone);
        let mut config = SessionConfig::new()
            .with_information_schema(true)
            .with_create_default_catalog_and_schema(true)
            .with_default_catalog_and_schema("spark_catalog", "default");
        if self.options.target_partitions > 0 {
            config = config.with_target_partitions(self.options.target_partitions);
        }
        config.options_mut().execution.time_zone = timezone;
        // Spark identifiers are case-insensitive; the resolver normalizes names itself.
        config.options_mut().sql_parser.enable_ident_normalization = false;
        let config = config.with_extension(spark);
        let runtime = RuntimeEnvBuilder::new().build_arc()?;
        let mut builder = SessionStateBuilder::new()
            .with_config(config)
            .with_runtime_env(runtime)
            .with_default_features()
            .with_spark_features();
        if let Some(customize) = &self.options.customize_state {
            builder = customize(key, builder)?;
        }
        let context = SessionContext::new_with_state(builder.build());
        // Fail early, with a clear message, if the customizer dropped the Spark session extension.
        context.extension::<SparkSession>().map_err(|_| {
            SparkError::internal(
                "the session state customizer must keep the SparkSession config extension",
            )
        })?;
        Ok(context)
    }
}

/// Access to extensions stored in the DataFusion session configuration.
pub(crate) trait SessionExtensionAccessor {
    fn extension<T: Send + Sync + 'static>(&self) -> SparkResult<Arc<T>>;
}

impl SessionExtensionAccessor for SessionContext {
    fn extension<T: Send + Sync + 'static>(&self) -> SparkResult<Arc<T>> {
        self.state().config().get_extension::<T>().ok_or_else(|| {
            SparkError::internal(format!(
                "session extension not found: {}",
                std::any::type_name::<T>()
            ))
        })
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use datafusion::arrow::array::{ArrayRef, Int64Array};
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
    use datafusion::prelude::SessionConfig;

    use super::*;

    fn add_one_udf() -> datafusion::logical_expr::ScalarUDF {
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

    #[tokio::test]
    async fn test_state_customizer_is_applied_per_session() -> SparkResult<()> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_in_hook = Arc::clone(&seen);
        let manager = SessionManager::new(SessionManagerOptions::default().with_state_customizer(
            move |key, mut builder| {
                seen_in_hook.lock()?.push(key.session_id.clone());
                builder
                    .scalar_functions()
                    .get_or_insert_default()
                    .push(Arc::new(add_one_udf()));
                Ok(builder)
            },
        ));

        let ctx = manager
            .get_or_create_session_context("s1".to_string(), "u".to_string())
            .await?;
        assert!(ctx.state().scalar_functions().contains_key("add_one"));
        // the server's own setup is still in place
        assert!(ctx.extension::<SparkSession>().is_ok());
        assert!(ctx.state().scalar_functions().contains_key("sha2"));

        // cached session: no second call; new session: one more call
        manager
            .get_or_create_session_context("s1".to_string(), "u".to_string())
            .await?;
        manager
            .get_or_create_session_context("s2".to_string(), "u".to_string())
            .await?;
        assert_eq!(*seen.lock()?, vec!["s1".to_string(), "s2".to_string()]);
        Ok(())
    }

    #[tokio::test]
    async fn test_state_customizer_must_keep_spark_extension() {
        let manager = SessionManager::new(
            SessionManagerOptions::default()
                .with_state_customizer(|_, builder| Ok(builder.with_config(SessionConfig::new()))),
        );
        let result = manager
            .get_or_create_session_context("s".to_string(), "u".to_string())
            .await;
        assert!(result.is_err());
    }
}
