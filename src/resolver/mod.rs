//! Resolves the [`spec`] intermediate representation into DataFusion logical plans.
//!
//! Every Spark relation is lowered to
//! standard DataFusion `LogicalPlan` nodes, and Spark functions are resolved against
//! DataFusion's built-in functions plus the `datafusion-spark` function library.
use std::sync::Arc;

use datafusion::arrow::datatypes as adt;
use datafusion::logical_expr::LogicalPlan;
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::SessionContext;

use crate::spec;

mod command;
pub mod config;
pub mod data_type;
pub mod error;
mod expression;
pub mod formatter;
mod function;
mod literal;
mod query;
mod show;
pub mod state;

pub use config::ResolverConfig;
use error::PlanResult;
use state::PlanResolverState;

use crate::resolver::data_type::DataTypeResolver;
use crate::resolver::formatter::SparkPlanFormatter;

/// A resolved logical plan, optionally with the output field names
/// (when they differ from the names in the plan schema).
pub struct NamedPlan {
    pub plan: LogicalPlan,
    pub fields: Option<Vec<String>>,
}

pub struct PlanResolver<'a> {
    ctx: &'a SessionContext,
    config: Arc<ResolverConfig>,
}

impl<'a> PlanResolver<'a> {
    pub fn new(ctx: &'a SessionContext, config: Arc<ResolverConfig>) -> Self {
        Self { ctx, config }
    }

    pub fn config(&self) -> &ResolverConfig {
        &self.config
    }

    pub(crate) fn formatter(&self) -> SparkPlanFormatter {
        SparkPlanFormatter
    }

    fn data_type_resolver(&self) -> DataTypeResolver {
        DataTypeResolver {
            session_timezone: Arc::clone(&self.config.session_timezone),
            default_timestamp_ltz: self.config.default_timestamp_type
                == config::DefaultTimestampType::TimestampLtz,
            use_large_var_types: self.config.arrow_use_large_var_types,
        }
    }

    pub fn resolve_data_type_for_plan(
        &self,
        data_type: &spec::DataType,
    ) -> PlanResult<adt::DataType> {
        Ok(self.data_type_resolver().resolve_data_type(data_type)?)
    }

    pub(crate) fn resolve_data_type(
        &self,
        data_type: &spec::DataType,
        _state: &mut PlanResolverState,
    ) -> PlanResult<adt::DataType> {
        Ok(self.data_type_resolver().resolve_data_type(data_type)?)
    }

    pub(crate) fn resolve_field(
        &self,
        field: &spec::Field,
        _state: &mut PlanResolverState,
    ) -> PlanResult<adt::Field> {
        Ok(self.data_type_resolver().resolve_field(field)?)
    }

    pub(crate) fn resolve_fields(
        &self,
        fields: &spec::Fields,
        _state: &mut PlanResolverState,
    ) -> PlanResult<adt::Fields> {
        Ok(self.data_type_resolver().resolve_fields(fields)?)
    }

    pub(crate) fn resolve_schema(
        &self,
        schema: spec::Schema,
        _state: &mut PlanResolverState,
    ) -> PlanResult<adt::Schema> {
        Ok(self.data_type_resolver().resolve_schema(schema)?)
    }

    pub(crate) fn resolve_timezone(
        &self,
        timestamp_type: &spec::TimestampType,
    ) -> PlanResult<Option<Arc<str>>> {
        Ok(self.data_type_resolver().resolve_timezone(timestamp_type)?)
    }

    /// Resolves a Spark plan into a DataFusion logical plan.
    /// Commands with side effects (e.g. creating views or writing data) are executed
    /// eagerly here, and the returned plan produces the command output (if any).
    pub async fn resolve_named_plan(&self, plan: spec::Plan) -> PlanResult<NamedPlan> {
        let mut state = PlanResolverState::new();
        let plan = match plan {
            spec::Plan::Query(query) => self.resolve_query_plan(query, &mut state).await?,
            spec::Plan::Command(command) => self.resolve_command_plan(command, &mut state).await?,
        };
        Ok(NamedPlan { plan, fields: None })
    }
}

/// Resolves the plan and creates a physical plan ready for execution.
pub async fn resolve_and_execute_plan(
    ctx: &SessionContext,
    config: Arc<ResolverConfig>,
    plan: spec::Plan,
) -> PlanResult<Arc<dyn ExecutionPlan>> {
    let resolver = PlanResolver::new(ctx, config);
    let NamedPlan { plan, fields: _ } = resolver.resolve_named_plan(plan).await?;
    let df = ctx.execute_logical_plan(plan).await?;
    Ok(df.create_physical_plan().await?)
}

/// Returns the explain string for the plan.
pub async fn explain_string(
    ctx: &SessionContext,
    config: Arc<ResolverConfig>,
    plan: spec::Plan,
    mode: spec::ExplainMode,
) -> PlanResult<String> {
    let resolver = PlanResolver::new(ctx, config);
    let NamedPlan { plan, fields: _ } = resolver.resolve_named_plan(plan).await?;
    show::explain_plan(ctx, plan, mode).await
}
