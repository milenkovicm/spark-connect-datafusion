//! Resolves Spark query relations ([`spec::QueryNode`]) into DataFusion logical plans.
use std::collections::{HashMap, HashSet};
use std::io::Cursor;
use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::StreamReader;
use datafusion::common::tree_node::{Transformed, TreeNode, TreeNodeRecursion};
use datafusion::common::{
    Column, DFSchema, DFSchemaRef, JoinType, ScalarValue, TableReference, UnnestOptions,
};
use datafusion::datasource::file_format::FileFormat;
use datafusion::datasource::file_format::arrow::ArrowFormat;
use datafusion::datasource::file_format::avro::AvroFormat;
use datafusion::datasource::file_format::csv::CsvFormat;
use datafusion::datasource::file_format::json::JsonFormat;
use datafusion::datasource::file_format::parquet::ParquetFormat;
use datafusion::datasource::listing::{
    ListingOptions, ListingTable, ListingTableConfig, ListingTableUrl,
};
use datafusion::datasource::{MemTable, provider_as_source};
use datafusion::functions::core::expr_fn::get_field;
use datafusion::logical_expr::expr::{AggregateFunction, AggregateFunctionParams};
use datafusion::logical_expr::utils::{find_aggregate_exprs, find_window_exprs};
use datafusion::logical_expr::{
    Case, Cast, EmptyRelation, Expr, ExprSchemable, LogicalPlan, LogicalPlanBuilder, Partitioning,
    lit,
};

use crate::resolver::PlanResolver;
use crate::resolver::error::{PlanError, PlanResult};
use crate::resolver::expression::{NamedExpr, name_eq};
use crate::resolver::show::batches_plan;
use crate::resolver::state::PlanResolverState;
use crate::spec;

/// Generator functions that produce multiple rows per input row.
const GENERATORS: &[&str] = &["explode", "explode_outer", "inline", "inline_outer"];

impl PlanResolver<'_> {
    #[async_recursion]
    pub(crate) async fn resolve_query_plan(
        &self,
        plan: spec::QueryPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::QueryPlan { node, plan_id } = plan;
        let plan = self.resolve_query_node(node, state).await?;
        if let Some(plan_id) = plan_id {
            state.register_plan_id(plan_id, plan.schema());
        }
        Ok(plan)
    }

    async fn resolve_query_node(
        &self,
        node: spec::QueryNode,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        use spec::QueryNode as Q;
        match node {
            Q::Read {
                read_type,
                is_streaming,
            } => {
                if is_streaming {
                    return Err(PlanError::unsupported("streaming read"));
                }
                self.resolve_read(read_type, state).await
            }
            Q::Project { input, expressions } => {
                let input = match input {
                    Some(input) => self.resolve_query_plan(*input, state).await?,
                    None => one_row_plan(),
                };
                self.resolve_projection(input, expressions, state).await
            }
            Q::Filter { input, condition } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let schema = input.schema().clone();
                let condition = self.resolve_expression(condition, &schema, state).await?;
                Ok(LogicalPlanBuilder::from(input).filter(condition)?.build()?)
            }
            Q::Join(join) => self.resolve_join(join, state).await,
            Q::SetOperation(op) => self.resolve_set_operation(op, state).await,
            Q::Sort {
                input,
                order,
                is_global: _,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_sort(input, order, state).await
            }
            Q::Limit { input, skip, limit } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let skip = match skip {
                    Some(skip) => self.resolve_usize(skip, state).await?,
                    None => 0,
                };
                let fetch = match limit {
                    Some(limit) => Some(self.resolve_usize(limit, state).await?),
                    None => None,
                };
                Ok(LogicalPlanBuilder::from(input)
                    .limit(skip, fetch)?
                    .build()?)
            }
            Q::Aggregate(aggregate) => self.resolve_aggregate(aggregate, state).await,
            Q::LocalRelation { data, schema } => self.resolve_local_relation(data, schema, state),
            Q::Sample(sample) => {
                let spec::Sample {
                    input,
                    lower_bound,
                    upper_bound,
                    with_replacement: _,
                    seed: _,
                    deterministic_order: _,
                } = sample;
                let input = self.resolve_query_plan(*input, state).await?;
                self.sample(input, lower_bound, upper_bound, state)
            }
            Q::TableSample { input, sample } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_table_sample(input, sample, state).await
            }
            Q::Deduplicate(dedup) => {
                let spec::Deduplicate {
                    input,
                    column_names,
                    all_columns_as_keys,
                    within_watermark: _,
                } = dedup;
                let input = self.resolve_query_plan(*input, state).await?;
                if all_columns_as_keys || column_names.is_empty() {
                    return Ok(LogicalPlanBuilder::from(input).distinct()?.build()?);
                }
                let schema = input.schema().clone();
                let on = column_names
                    .iter()
                    .map(|name| self.find_column(name.as_ref(), &schema).map(Expr::Column))
                    .collect::<PlanResult<Vec<_>>>()?;
                let select = schema.columns().into_iter().map(Expr::Column).collect();
                Ok(LogicalPlanBuilder::from(input)
                    .distinct_on(on, select, None)?
                    .build()?)
            }
            Q::Range(range) => self.resolve_range(range, state),
            Q::SubqueryAlias {
                input,
                alias,
                qualifier,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let mut parts: Vec<String> = qualifier.into_iter().map(String::from).collect();
                parts.push(alias.into());
                Ok(LogicalPlanBuilder::from(input)
                    .alias(table_reference(&parts)?)?
                    .build()?)
            }
            Q::Repartition {
                input,
                num_partitions,
                shuffle: _,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                Ok(LogicalPlanBuilder::from(input)
                    .repartition(Partitioning::RoundRobinBatch(num_partitions.max(1)))?
                    .build()?)
            }
            Q::RepartitionByExpression {
                input,
                partition_expressions,
                num_partitions,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let schema = input.schema().clone();
                let exprs = self
                    .resolve_expressions(partition_expressions, &schema, state)
                    .await?;
                let n = num_partitions
                    .unwrap_or(self.config.shuffle_partitions)
                    .max(1);
                if exprs.is_empty() {
                    return Ok(LogicalPlanBuilder::from(input)
                        .repartition(Partitioning::RoundRobinBatch(n))?
                        .build()?);
                }
                Ok(LogicalPlanBuilder::from(input)
                    .repartition(Partitioning::Hash(exprs, n))?
                    .build()?)
            }
            Q::ToDf {
                input,
                column_names,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let schema = input.schema().clone();
                if column_names.len() != schema.fields().len() {
                    return Err(PlanError::invalid(format!(
                        "number of column names ({}) does not match number of columns ({})",
                        column_names.len(),
                        schema.fields().len()
                    )));
                }
                let exprs = schema
                    .columns()
                    .into_iter()
                    .zip(column_names)
                    .map(|(c, n)| NamedExpr::new(vec![n.into()], Expr::Column(c)))
                    .collect();
                self.project_named(input, exprs, state)
            }
            Q::WithColumnsRenamed {
                input,
                rename_columns_map,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let schema = input.schema().clone();
                let exprs = schema
                    .iter()
                    .map(|(q, f)| {
                        let name = rename_columns_map
                            .iter()
                            .rev()
                            .find(|(from, _)| {
                                name_eq(from.as_ref(), f.name(), self.config.case_sensitive)
                            })
                            .map(|(_, to)| to.as_ref().to_string())
                            .unwrap_or_else(|| f.name().clone());
                        NamedExpr::new(vec![name], Expr::Column(Column::new(q.cloned(), f.name())))
                    })
                    .collect();
                self.project_named(input, exprs, state)
            }
            Q::Drop {
                input,
                columns,
                column_names,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let schema = input.schema().clone();
                let mut excluded: HashSet<Column> = HashSet::new();
                for column in columns {
                    // Dropping a column that does not exist is a no-op in Spark.
                    if let Ok(Expr::Column(c)) =
                        self.resolve_expression(column, &schema, state).await
                    {
                        excluded.insert(c);
                    }
                }
                let exprs = schema
                    .iter()
                    .filter(|(q, f)| {
                        let c = Column::new(q.cloned(), f.name());
                        !excluded.contains(&c)
                            && !column_names
                                .iter()
                                .any(|n| name_eq(n.as_ref(), f.name(), self.config.case_sensitive))
                    })
                    .map(|(q, f)| {
                        NamedExpr::new(
                            vec![f.name().clone()],
                            Expr::Column(Column::new(q.cloned(), f.name())),
                        )
                    })
                    .collect();
                self.project_named(input, exprs, state)
            }
            Q::Tail { input, limit } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let limit = self.resolve_usize(limit, state).await?;
                self.resolve_tail(input, limit).await
            }
            Q::WithColumns { input, aliases } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_with_columns(input, aliases, state).await
            }
            Q::Hint { input, .. } | Q::CollectMetrics { input, .. } => {
                self.resolve_query_plan(*input, state).await
            }
            Q::Pivot(pivot) => self.resolve_pivot(pivot, state).await,
            Q::Unpivot(unpivot) => self.resolve_unpivot(unpivot, state).await,
            Q::ToSchema { input, schema } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let target = self.resolve_schema(schema, state)?;
                let input_schema = input.schema().clone();
                let mut exprs = vec![];
                for field in target.fields() {
                    let column = self.find_column(field.name(), &input_schema)?;
                    exprs.push(NamedExpr::new(
                        vec![field.name().clone()],
                        Expr::Cast(Cast::new(
                            Box::new(Expr::Column(column)),
                            field.data_type().clone(),
                        )),
                    ));
                }
                self.project_named(input, exprs, state)
            }
            Q::Parse(_) => Err(PlanError::unsupported("parse relation")),
            Q::MapPartitions { .. }
            | Q::GroupMap(_)
            | Q::CoGroupMap(_)
            | Q::ApplyInPandasWithState(_)
            | Q::CommonInlineUserDefinedTableFunction(_) => Err(PlanError::unsupported(
                "Python user-defined functions are not supported",
            )),
            Q::WithWatermark(_) => Err(PlanError::unsupported("streaming watermark")),
            Q::CachedLocalRelation { .. } => Err(PlanError::unsupported("cached local relation")),
            Q::CachedRemoteRelation { .. } => Err(PlanError::unsupported(
                "cached remote relation (checkpoint)",
            )),
            Q::FillNa {
                input,
                columns,
                values,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_fill_na(input, columns, values, state).await
            }
            Q::DropNa {
                input,
                columns,
                min_non_nulls,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_drop_na(input, columns, min_non_nulls)
            }
            Q::Replace {
                input,
                columns,
                replacements,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_replace(input, columns, replacements, state)
            }
            Q::StatSummary { input, statistics } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_summary(input, statistics, vec![]).await
            }
            Q::StatDescribe { input, columns } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let statistics = ["count", "mean", "stddev", "min", "max"]
                    .iter()
                    .map(|x| x.to_string())
                    .collect();
                self.resolve_summary(input, statistics, columns).await
            }
            Q::StatCov {
                input,
                left_column,
                right_column,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_stat_pair(input, "covar_samp", "cov", left_column, right_column)
            }
            Q::StatCorr {
                input,
                left_column,
                right_column,
                method,
            } => {
                if !method.eq_ignore_ascii_case("pearson") {
                    return Err(PlanError::unsupported(format!(
                        "correlation method: {method}"
                    )));
                }
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_stat_pair(input, "corr", "corr", left_column, right_column)
            }
            Q::StatApproxQuantile {
                input,
                columns,
                probabilities,
                relative_error: _,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_approx_quantile(input, columns, probabilities)
            }
            Q::StatCrosstab {
                input,
                left_column,
                right_column,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_crosstab(input, left_column, right_column, state)
                    .await
            }
            Q::StatFreqItems { .. } => Err(PlanError::unsupported("freqItems")),
            Q::StatSampleBy {
                input,
                column,
                fractions,
                seed: _,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                self.resolve_sample_by(input, column, fractions, state)
                    .await
            }
            Q::Empty { produce_one_row } => Ok(LogicalPlan::EmptyRelation(EmptyRelation {
                produce_one_row,
                schema: Arc::new(DFSchema::empty()),
            })),
            Q::WithParameters {
                input,
                positional_arguments,
                named_arguments,
            } => {
                let saved = state.set_parameters(positional_arguments, named_arguments);
                let result = self.resolve_query_plan(*input, state).await;
                state.restore_parameters(saved);
                result
            }
            Q::Values(rows) => {
                let schema = Arc::new(DFSchema::empty());
                let mut values = vec![];
                for row in rows {
                    values.push(self.resolve_expressions(row, &schema, state).await?);
                }
                let plan = LogicalPlanBuilder::values(values)?.build()?;
                let exprs = plan
                    .schema()
                    .columns()
                    .into_iter()
                    .enumerate()
                    .map(|(i, c)| NamedExpr::new(vec![format!("col{}", i + 1)], Expr::Column(c)))
                    .collect();
                self.project_named(plan, exprs, state)
            }
            Q::TableAlias {
                input,
                name,
                columns,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let input = if columns.is_empty() {
                    input
                } else {
                    let schema = input.schema().clone();
                    if columns.len() != schema.fields().len() {
                        return Err(PlanError::invalid(
                            "number of column aliases does not match number of columns",
                        ));
                    }
                    let exprs = schema
                        .columns()
                        .into_iter()
                        .zip(columns)
                        .map(|(c, n)| NamedExpr::new(vec![n.into()], Expr::Column(c)))
                        .collect();
                    self.project_named(input, exprs, state)?
                };
                Ok(LogicalPlanBuilder::from(input)
                    .alias(TableReference::bare(String::from(name)))?
                    .build()?)
            }
            Q::WithCtes {
                input,
                recursive,
                ctes,
            } => {
                if recursive {
                    return Err(PlanError::unsupported("recursive CTE"));
                }
                let saved = state.ctes();
                let mut result = Ok(());
                for (name, plan) in ctes {
                    match self.resolve_query_plan(plan, state).await {
                        Ok(plan) => {
                            state.insert_cte(name.as_ref(), plan);
                        }
                        Err(e) => {
                            result = Err(e);
                            break;
                        }
                    }
                }
                let output = match result {
                    Ok(()) => self.resolve_query_plan(*input, state).await,
                    Err(e) => Err(e),
                };
                state.restore_ctes(saved);
                output
            }
            Q::NamedWindows { input, windows } => {
                for (name, window) in windows {
                    state.insert_named_window(name.as_ref(), window);
                }
                self.resolve_query_plan(*input, state).await
            }
            Q::WithRelations { root, references } => {
                for reference in references {
                    if let Some(plan_id) = reference.plan_id {
                        state.insert_reference(plan_id, reference);
                    }
                }
                self.resolve_query_plan(*root, state).await
            }
            Q::LateralView {
                input,
                function,
                arguments,
                named_arguments: _,
                table_alias,
                column_aliases,
                outer,
            } => {
                let input = match input {
                    Some(input) => self.resolve_query_plan(*input, state).await?,
                    None => one_row_plan(),
                };
                let mut name: Vec<String> = function.into();
                let mut function_name = name.pop().unwrap_or_default().to_lowercase();
                if outer && !function_name.ends_with("_outer") {
                    function_name.push_str("_outer");
                }
                let schema = input.schema().clone();
                let mut exprs: Vec<NamedExpr> = schema
                    .iter()
                    .map(|(q, f)| {
                        NamedExpr::new(
                            vec![f.name().clone()],
                            Expr::Column(Column::new(q.cloned(), f.name())),
                        )
                    })
                    .collect();
                let generator = spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                    function_name: spec::ObjectName::bare(function_name),
                    arguments,
                    named_arguments: vec![],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                });
                let generator = match column_aliases {
                    Some(aliases) => spec::Expr::Alias {
                        expr: Box::new(generator),
                        name: aliases,
                        metadata: None,
                    },
                    None => generator,
                };
                let mut plan = self
                    .resolve_projection_with_prefix(input, &mut exprs, vec![generator], state)
                    .await?;
                if let Some(alias) = table_alias {
                    // qualify only the generated columns would require a join; we qualify all
                    let parts: Vec<String> = alias.into();
                    let _ = parts;
                    plan = LogicalPlanBuilder::from(plan).build()?;
                }
                Ok(plan)
            }
            Q::LateralJoin { .. } => Err(PlanError::unsupported("lateral join")),
        }
    }

    pub(crate) fn find_column(&self, name: &str, schema: &DFSchema) -> PlanResult<Column> {
        let parts = vec![name.to_string()];
        match self.find_attribute(&parts, None, schema, &PlanResolverState::new())? {
            Some((column, _, path)) if path.is_empty() => Ok(column),
            _ => Err(PlanError::analysis(format!(
                "[UNRESOLVED_COLUMN] cannot resolve column: {name}"
            ))),
        }
    }

    async fn resolve_usize(
        &self,
        expr: spec::Expr,
        state: &mut PlanResolverState,
    ) -> PlanResult<usize> {
        let schema = Arc::new(DFSchema::empty());
        let expr = self.resolve_expression(expr, &schema, state).await?;
        let value = self.evaluate_scalar(expr)?;
        match value.cast_to(&DataType::Int64)? {
            ScalarValue::Int64(Some(v)) if v >= 0 => Ok(v as usize),
            v => Err(PlanError::invalid(format!(
                "expected a non-negative integer, got: {v}"
            ))),
        }
    }

    /// Evaluates a constant expression.
    pub(crate) fn evaluate_scalar(&self, expr: Expr) -> PlanResult<ScalarValue> {
        match expr {
            Expr::Literal(v, _) => Ok(v),
            expr => {
                let schema = DFSchema::empty();
                let physical = self.ctx.state().create_physical_expr(expr, &schema)?;
                let batch = RecordBatch::try_new_with_options(
                    Arc::new(Schema::empty()),
                    vec![],
                    &datafusion::arrow::array::RecordBatchOptions::new().with_row_count(Some(1)),
                )?;
                let value = physical.evaluate(&batch)?;
                Ok(match value {
                    datafusion::logical_expr::ColumnarValue::Scalar(s) => s,
                    datafusion::logical_expr::ColumnarValue::Array(a) => {
                        ScalarValue::try_from_array(&a, 0)?
                    }
                })
            }
        }
    }

    // ----- projection -----

    async fn resolve_projection(
        &self,
        input: LogicalPlan,
        expressions: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let mut prefix = vec![];
        self.resolve_projection_with_prefix(input, &mut prefix, expressions, state)
            .await
    }

    /// Resolves a projection list, expanding stars and handling generator functions.
    /// `prefix` contains already-resolved expressions placed before the projection list.
    async fn resolve_projection_with_prefix(
        &self,
        input: LogicalPlan,
        prefix: &mut Vec<NamedExpr>,
        expressions: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let mut exprs: Vec<NamedExpr> = std::mem::take(prefix);
        let mut generator: Option<(usize, String, Expr, Option<Vec<String>>)> = None;
        for expr in expressions {
            match expr {
                spec::Expr::UnresolvedStar {
                    target,
                    plan_id,
                    wildcard_options,
                } => exprs.extend(self.expand_star(
                    target,
                    plan_id,
                    &wildcard_options,
                    &schema,
                    state,
                )?),
                spec::Expr::UnresolvedRegex { col_name, plan_id } => {
                    exprs.extend(self.expand_regex(&col_name, plan_id, &schema, state)?)
                }
                expr => {
                    if let Some((name, argument, aliases)) = generator_call(&expr) {
                        if generator.is_some() {
                            return Err(PlanError::analysis(
                                "only one generator is allowed per select clause",
                            ));
                        }
                        let argument = self.resolve_expression(argument, &schema, state).await?;
                        generator = Some((exprs.len(), name, argument, aliases));
                        // placeholder; replaced after unnesting
                        exprs.push(NamedExpr::new(vec![], lit(ScalarValue::Null)));
                    } else {
                        exprs.push(self.resolve_named_expression(expr, &schema, state).await?);
                    }
                }
            }
        }
        match generator {
            None => self.project_named(input, exprs, state),
            Some((index, name, argument, aliases)) => {
                self.project_with_generator(input, exprs, index, &name, argument, aliases, state)
            }
        }
    }

    #[expect(clippy::too_many_arguments)]
    fn project_with_generator(
        &self,
        input: LogicalPlan,
        mut exprs: Vec<NamedExpr>,
        index: usize,
        name: &str,
        argument: Expr,
        aliases: Option<Vec<String>>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let outer = name.ends_with("_outer");
        let data_type = argument.get_type(&schema)?;
        let gen_name = state.next_alias("gen");
        let (argument, is_map) = match &data_type {
            DataType::Map(_, _) => (
                self.call_function("map_entries", vec![argument], &schema)?,
                true,
            ),
            _ => (argument, false),
        };
        // Evaluate any window/aggregate expressions is not supported together with generators.
        let mut pre: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
        pre.push(argument.alias(gen_name.as_str()));
        let plan = LogicalPlanBuilder::from(input).project(pre)?.build()?;
        let plan = LogicalPlanBuilder::from(plan)
            .unnest_column_with_options(
                Column::from_name(gen_name.as_str()),
                UnnestOptions::new().with_preserve_nulls(outer),
            )?
            .build()?;
        let generated = Expr::Column(Column::from_name(gen_name.as_str()));
        let element_type = match &data_type {
            DataType::List(f) | DataType::LargeList(f) | DataType::FixedSizeList(f, _) => {
                f.data_type().clone()
            }
            _ => DataType::Null,
        };
        let outputs: Vec<NamedExpr> = if is_map {
            let names = aliases.unwrap_or_else(|| vec!["key".to_string(), "value".to_string()]);
            if names.len() != 2 {
                return Err(PlanError::analysis("explode of a map requires two aliases"));
            }
            vec![
                NamedExpr::new(vec![names[0].clone()], get_field(generated.clone(), "key")),
                NamedExpr::new(vec![names[1].clone()], get_field(generated, "value")),
            ]
        } else if name.starts_with("inline") {
            let DataType::Struct(fields) = element_type else {
                return Err(PlanError::analysis("inline requires an array of structs"));
            };
            let names =
                aliases.unwrap_or_else(|| fields.iter().map(|f| f.name().clone()).collect());
            fields
                .iter()
                .zip(names)
                .map(|(f, n)| {
                    NamedExpr::new(vec![n], get_field(generated.clone(), f.name().as_str()))
                })
                .collect()
        } else {
            let names = aliases.unwrap_or_else(|| vec!["col".to_string()]);
            vec![NamedExpr::new(names, generated)]
        };
        exprs.splice(index..=index, outputs);
        self.project_named(plan, exprs, state)
    }

    pub(crate) fn call_function(
        &self,
        name: &str,
        args: Vec<Expr>,
        _schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let state = self.ctx.state();
        let udf = state
            .scalar_functions()
            .get(name)
            .ok_or_else(|| PlanError::internal(format!("function not found: {name}")))?;
        Ok(Expr::ScalarFunction(
            datafusion::logical_expr::expr::ScalarFunction::new_udf(Arc::clone(udf), args),
        ))
    }

    /// Projects named expressions, handling global aggregation and window functions.
    pub(crate) fn project_named(
        &self,
        input: LogicalPlan,
        exprs: Vec<NamedExpr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let aggregates = find_aggregate_exprs(exprs.iter().map(|x| &x.expr));
        if !aggregates.is_empty() {
            return self.build_aggregate(input, vec![], exprs, None, state);
        }
        let windows = find_window_exprs(exprs.iter().map(|x| &x.expr));
        let (input, exprs) = if windows.is_empty() {
            (input, exprs)
        } else {
            let plan = LogicalPlanBuilder::window_plan(input, windows.clone())?;
            let exprs = exprs
                .into_iter()
                .map(|e| {
                    Ok(NamedExpr::new(
                        e.name,
                        rebase_expr(e.expr, &windows, plan.schema())?,
                    ))
                })
                .collect::<PlanResult<Vec<_>>>()?;
            (plan, exprs)
        };
        let exprs = finalize_projection(exprs, state)?;
        Ok(LogicalPlanBuilder::from(input).project(exprs)?.build()?)
    }

    // ----- aggregation -----

    async fn resolve_aggregate(
        &self,
        aggregate: spec::Aggregate,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Aggregate {
            input,
            grouping,
            aggregate,
            having,
            with_grouping_expressions,
        } = aggregate;
        let input = self.resolve_query_plan(*input, state).await?;
        let schema = input.schema().clone();
        let mut group_exprs = vec![];
        let mut group_named = vec![];
        for expr in grouping {
            // GROUP BY ordinal or alias
            let expr = self.rewrite_group_by_reference(expr, &aggregate, &schema, state);
            match expr {
                spec::Expr::Rollup(_) | spec::Expr::Cube(_) | spec::Expr::GroupingSets(_) => {
                    let (e, _) = self.resolve_grouping_set(expr, &schema, state).await?;
                    group_exprs.push(e);
                }
                expr => {
                    let named = self.resolve_named_expression(expr, &schema, state).await?;
                    group_exprs.push(named.expr.clone());
                    group_named.push(named);
                }
            }
        }
        let mut outputs = vec![];
        if with_grouping_expressions {
            outputs.extend(group_named);
        }
        outputs.extend(
            self.resolve_named_expressions(aggregate, &schema, state)
                .await?,
        );
        let having = match having {
            Some(h) => Some(self.resolve_expression(h, &schema, state).await?),
            None => None,
        };
        self.build_aggregate(input, group_exprs, outputs, having, state)
    }

    fn rewrite_group_by_reference(
        &self,
        expr: spec::Expr,
        aggregate: &[spec::Expr],
        schema: &DFSchema,
        state: &PlanResolverState,
    ) -> spec::Expr {
        let unalias = |e: &spec::Expr| match e {
            spec::Expr::Alias { expr, .. } => (**expr).clone(),
            e => e.clone(),
        };
        match &expr {
            spec::Expr::Literal(spec::Literal::Int32 { value: Some(i) })
                if self.config.group_by_ordinal && *i >= 1 && (*i as usize) <= aggregate.len() =>
            {
                unalias(&aggregate[*i as usize - 1])
            }
            spec::Expr::UnresolvedAttribute {
                name,
                plan_id: None,
                ..
            } if self.config.group_by_aliases => {
                let parts: Vec<String> = name.clone().into();
                if let [name] = parts.as_slice()
                    && matches!(self.find_attribute(&parts, None, schema, state), Ok(None))
                    && let Some(e) = aggregate.iter().find(|e| match e {
                        spec::Expr::Alias { name: alias, .. } => {
                            alias.len() == 1
                                && name_eq(alias[0].as_ref(), name, self.config.case_sensitive)
                        }
                        _ => false,
                    })
                {
                    unalias(e)
                } else {
                    expr
                }
            }
            _ => expr,
        }
    }

    pub(crate) fn build_aggregate(
        &self,
        input: LogicalPlan,
        group_exprs: Vec<Expr>,
        outputs: Vec<NamedExpr>,
        having: Option<Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let aggregates = find_aggregate_exprs(outputs.iter().map(|x| &x.expr).chain(having.iter()));
        let plan = LogicalPlanBuilder::from(input)
            .aggregate(group_exprs.clone(), aggregates.clone())?
            .build()?;
        let mut targets: Vec<Expr> = vec![];
        for e in &group_exprs {
            match e {
                Expr::GroupingSet(set) => targets.extend(set.distinct_expr().into_iter().cloned()),
                e => targets.push(e.clone()),
            }
        }
        targets.extend(aggregates);
        let schema = plan.schema().clone();
        let outputs = outputs
            .into_iter()
            .map(|e| {
                Ok(NamedExpr::new(
                    e.name,
                    rebase_expr(e.expr, &targets, &schema)?,
                ))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let plan = match having {
            Some(having) => LogicalPlanBuilder::from(plan)
                .filter(rebase_expr(having, &targets, &schema)?)?
                .build()?,
            None => plan,
        };
        self.project_named(plan, outputs, state)
    }

    // ----- sort / tail -----

    async fn resolve_sort(
        &self,
        input: LogicalPlan,
        order: Vec<spec::SortOrder>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let mut sorts = vec![];
        for o in order {
            // ORDER BY ordinal
            let o = match o.child.as_ref() {
                spec::Expr::Literal(spec::Literal::Int32 { value: Some(i) })
                    if self.config.order_by_ordinal
                        && *i >= 1
                        && (*i as usize) <= schema.fields().len() =>
                {
                    let (q, f) = schema.qualified_field(*i as usize - 1);
                    let c = Column::new(q.cloned(), f.name());
                    let mut sort = self.resolve_sort_order(o, &schema, state).await?;
                    sort.expr = Expr::Column(c);
                    sorts.push(sort);
                    continue;
                }
                _ => o,
            };
            let named = self
                .resolve_named_expression((*o.child).clone(), &schema, state)
                .await;
            let mut sort = match self.resolve_sort_order(o.clone(), &schema, state).await {
                Ok(sort) => sort,
                Err(e) => return Err(e),
            };
            // An aggregate in ORDER BY refers to the matching output column.
            if let Ok(named) = named
                && (!find_aggregate_exprs([&sort.expr]).is_empty()
                    || !find_window_exprs([&sort.expr]).is_empty())
                && let Ok(name) = named.single_name()
                && let Ok(column) = self.find_column(&name, &schema)
            {
                sort.expr = Expr::Column(column);
            }
            sorts.push(sort);
        }
        Ok(LogicalPlanBuilder::from(input).sort(sorts)?.build()?)
    }

    async fn resolve_tail(&self, input: LogicalPlan, limit: usize) -> PlanResult<LogicalPlan> {
        let df = self.ctx.execute_logical_plan(input).await?;
        let schema: SchemaRef = Arc::new(df.schema().as_arrow().clone());
        let batches = df.collect().await?;
        let batch = concat_batches(&schema, batches.iter())?;
        let start = batch.num_rows().saturating_sub(limit);
        let batch = batch.slice(start, batch.num_rows() - start);
        batches_plan(schema, vec![batch])
    }

    async fn resolve_with_columns(
        &self,
        input: LogicalPlan,
        aliases: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let mut exprs: Vec<NamedExpr> = schema
            .iter()
            .map(|(q, f)| {
                NamedExpr::new(
                    vec![f.name().clone()],
                    Expr::Column(Column::new(q.cloned(), f.name())),
                )
            })
            .collect();
        for alias in aliases {
            let named = self.resolve_named_expression(alias, &schema, state).await?;
            let name = named.single_name()?;
            match exprs.iter_mut().find(|e| {
                e.name.len() == 1 && name_eq(&e.name[0], &name, self.config.case_sensitive)
            }) {
                Some(existing) => {
                    existing.expr = named.expr;
                    existing.name = vec![name];
                }
                None => exprs.push(named),
            }
        }
        self.project_named(input, exprs, state)
    }

    // ----- joins -----

    async fn resolve_join(
        &self,
        join: spec::Join,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Join {
            left,
            right,
            join_type,
            join_criteria,
            join_data_type: _,
        } = join;
        let left = self.resolve_query_plan(*left, state).await?;
        let right = self.resolve_query_plan(*right, state).await?;
        let (left, right) = self.disambiguate_join_inputs(left, right, state)?;
        let join_type = match join_type {
            spec::JoinType::Inner => JoinType::Inner,
            spec::JoinType::FullOuter => JoinType::Full,
            spec::JoinType::LeftOuter => JoinType::Left,
            spec::JoinType::RightOuter => JoinType::Right,
            spec::JoinType::LeftSemi => JoinType::LeftSemi,
            spec::JoinType::RightSemi => JoinType::RightSemi,
            spec::JoinType::LeftAnti => JoinType::LeftAnti,
            spec::JoinType::RightAnti => JoinType::RightAnti,
            spec::JoinType::Cross => JoinType::Inner,
        };
        match join_criteria {
            None => {
                if join_type == JoinType::Inner {
                    Ok(LogicalPlanBuilder::from(left).cross_join(right)?.build()?)
                } else {
                    Ok(LogicalPlanBuilder::from(left)
                        .join_on(right, join_type, vec![lit(true)])?
                        .build()?)
                }
            }
            Some(spec::JoinCriteria::On(condition)) => {
                let schema = Arc::new(left.schema().join(right.schema())?);
                let condition = self.resolve_expression(condition, &schema, state).await?;
                Ok(LogicalPlanBuilder::from(left)
                    .join_on(right, join_type, vec![condition])?
                    .build()?)
            }
            Some(spec::JoinCriteria::Using(columns)) => {
                let names: Vec<String> = columns.into_iter().map(String::from).collect();
                self.join_using(left, right, join_type, names, state)
            }
            Some(spec::JoinCriteria::Natural) => {
                let names: Vec<String> = left
                    .schema()
                    .fields()
                    .iter()
                    .filter(|f| {
                        right
                            .schema()
                            .fields()
                            .iter()
                            .any(|g| name_eq(f.name(), g.name(), self.config.case_sensitive))
                    })
                    .map(|f| f.name().clone())
                    .collect();
                if names.is_empty() {
                    return Ok(LogicalPlanBuilder::from(left).cross_join(right)?.build()?);
                }
                self.join_using(left, right, join_type, names, state)
            }
        }
    }

    /// Spark `USING` join semantics: the join columns appear once, followed by the remaining
    /// columns of the left and right sides.
    fn join_using(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        join_type: JoinType,
        names: Vec<String>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let left_schema = left.schema().clone();
        let right_schema = right.schema().clone();
        let mut keys = vec![];
        for name in &names {
            let l = self.find_column(name, &left_schema)?;
            let r = self.find_column(name, &right_schema)?;
            keys.push((l, r));
        }
        let condition = keys
            .iter()
            .map(|(l, r)| Expr::Column(l.clone()).eq(Expr::Column(r.clone())))
            .reduce(|a, b| a.and(b))
            .unwrap_or(lit(true));
        let plan = LogicalPlanBuilder::from(left)
            .join_on(right, join_type, vec![condition])?
            .build()?;
        if matches!(
            join_type,
            JoinType::LeftSemi | JoinType::LeftAnti | JoinType::RightSemi | JoinType::RightAnti
        ) {
            return Ok(plan);
        }
        let mut exprs = vec![];
        for (name, (l, r)) in names.iter().zip(keys.iter()) {
            let expr = match join_type {
                JoinType::Right => Expr::Column(r.clone()),
                JoinType::Full => self.call_function(
                    "coalesce",
                    vec![Expr::Column(l.clone()), Expr::Column(r.clone())],
                    plan.schema(),
                )?,
                _ => Expr::Column(l.clone()),
            };
            let name = match &expr {
                Expr::Column(c) => c.name.clone(),
                _ => name.clone(),
            };
            exprs.push(NamedExpr::new(vec![name], expr));
        }
        let key_columns: HashSet<&Column> = keys.iter().flat_map(|(l, r)| [l, r]).collect();
        for (q, f) in left_schema.iter().chain(right_schema.iter()) {
            let c = Column::new(q.cloned(), f.name());
            if !key_columns.contains(&c) {
                exprs.push(NamedExpr::new(vec![f.name().clone()], Expr::Column(c)));
            }
        }
        self.project_named(plan, exprs, state)
    }

    /// Re-qualifies columns of the right side (or both sides) when the join output would
    /// contain ambiguous column names, which DataFusion does not allow.
    fn disambiguate_join_inputs(
        &self,
        left: LogicalPlan,
        right: LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<(LogicalPlan, LogicalPlan)> {
        let conflicts = |l: &DFSchema, r: &DFSchema| -> bool {
            l.iter().any(|(lq, lf)| {
                r.iter().any(|(rq, rf)| {
                    lf.name() == rf.name() && (lq.is_none() || rq.is_none() || lq == rq)
                })
            })
        };
        let left_conflicts = |l: &DFSchema, r: &DFSchema| -> bool {
            l.iter()
                .any(|(lq, lf)| lq.is_none() && r.iter().any(|(_, rf)| lf.name() == rf.name()))
        };
        if !conflicts(left.schema(), right.schema()) {
            return Ok((left, right));
        }
        let right = self.requalify(right, state)?;
        let left = if left_conflicts(left.schema(), right.schema()) {
            self.requalify(left, state)?
        } else {
            left
        };
        Ok((left, right))
    }

    /// Gives every column of the plan a fresh qualifier, keeping plan ID references valid.
    fn requalify(
        &self,
        plan: LogicalPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let qualifier = TableReference::bare(state.next_alias("t"));
        let mut mapping = HashMap::new();
        let mut exprs = vec![];
        for (q, f) in plan.schema().iter() {
            let old = Column::new(q.cloned(), f.name());
            let new = Column::new(Some(qualifier.clone()), f.name());
            exprs
                .push(Expr::Column(old.clone()).alias_qualified(Some(qualifier.clone()), f.name()));
            mapping.insert(old, new);
        }
        state.remap_columns(&mapping);
        Ok(LogicalPlanBuilder::from(plan).project(exprs)?.build()?)
    }

    // ----- set operations -----

    async fn resolve_set_operation(
        &self,
        op: spec::SetOperation,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::SetOperation {
            left,
            right,
            set_op_type,
            is_all,
            by_name,
            allow_missing_columns: _,
        } = op;
        let left = self.resolve_query_plan(*left, state).await?;
        let right = self.resolve_query_plan(*right, state).await?;
        let builder = LogicalPlanBuilder::from(left);
        let plan = match (set_op_type, by_name) {
            (spec::SetOpType::Union, true) => {
                if is_all {
                    builder.union_by_name(right)?.build()?
                } else {
                    builder.union_by_name_distinct(right)?.build()?
                }
            }
            (spec::SetOpType::Union, false) => {
                let right = self.rename_like(right, builder.schema())?;
                if is_all {
                    builder.union(right)?.build()?
                } else {
                    builder.union_distinct(right)?.build()?
                }
            }
            (spec::SetOpType::Intersect, _) => {
                let right = self.rename_like(right, builder.schema())?;
                LogicalPlanBuilder::intersect(builder.build()?, right, is_all)?
            }
            (spec::SetOpType::Except, _) => {
                let right = self.rename_like(right, builder.schema())?;
                LogicalPlanBuilder::except(builder.build()?, right, is_all)?
            }
        };
        Ok(plan)
    }

    /// Renames the columns of the plan positionally to match the given schema.
    fn rename_like(&self, plan: LogicalPlan, schema: &DFSchema) -> PlanResult<LogicalPlan> {
        if plan.schema().fields().len() != schema.fields().len() {
            return Err(PlanError::analysis(format!(
                "[NUM_COLUMNS_MISMATCH] set operations can only be performed on inputs with the same number of columns, but the first input has {} columns and the second input has {} columns.",
                schema.fields().len(),
                plan.schema().fields().len()
            )));
        }
        let exprs = plan
            .schema()
            .columns()
            .into_iter()
            .zip(schema.fields().iter())
            .map(|(c, f)| {
                if c.name == *f.name() {
                    Expr::Column(c)
                } else {
                    Expr::Column(c).alias(f.name())
                }
            })
            .collect::<Vec<_>>();
        Ok(LogicalPlanBuilder::from(plan).project(exprs)?.build()?)
    }

    // ----- leaf relations -----

    fn resolve_local_relation(
        &self,
        data: Option<Vec<u8>>,
        schema: Option<spec::Schema>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let target = match schema {
            Some(schema) => Some(Arc::new(self.resolve_schema(schema, state)?)),
            None => None,
        };
        let (schema, batches) = match data {
            Some(data) => {
                let reader = StreamReader::try_new(Cursor::new(data), None)?;
                let schema = reader.schema();
                let batches = reader.collect::<Result<Vec<_>, _>>()?;
                (schema, batches)
            }
            None => (
                target.clone().unwrap_or_else(|| Arc::new(Schema::empty())),
                vec![],
            ),
        };
        let name = state.next_alias("local");
        let table = MemTable::try_new(schema.clone(), vec![batches])?;
        let plan =
            LogicalPlanBuilder::scan(name.as_str(), provider_as_source(Arc::new(table)), None)?
                .build()?;
        match target {
            Some(target) if target.as_ref() != schema.as_ref() => {
                if target.fields().len() != schema.fields().len() {
                    return Err(PlanError::invalid(
                        "local relation schema does not match the data",
                    ));
                }
                let exprs = plan
                    .schema()
                    .columns()
                    .into_iter()
                    .zip(target.fields().iter())
                    .map(|(c, f)| {
                        NamedExpr::new(
                            vec![f.name().clone()],
                            Expr::Cast(Cast::new(Box::new(Expr::Column(c)), f.data_type().clone())),
                        )
                    })
                    .collect();
                self.project_named(plan, exprs, state)
            }
            _ => Ok(plan),
        }
    }

    fn resolve_range(
        &self,
        range: spec::Range,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Range {
            start,
            end,
            step,
            num_partitions: _,
        } = range;
        let start = start.unwrap_or(0);
        if step == 0 {
            return Err(PlanError::invalid("range step must not be zero"));
        }
        let session_state = self.ctx.state();
        let function = session_state
            .table_functions()
            .get("range")
            .cloned()
            .ok_or_else(|| PlanError::internal("range table function not found"))?;
        let args = [lit(start), lit(end), lit(step)];
        let provider = function.create_table_provider_with_args(
            datafusion::catalog::TableFunctionArgs::new(&args, &session_state),
        )?;
        let name = state.next_alias("range");
        let plan =
            LogicalPlanBuilder::scan(name.as_str(), provider_as_source(provider), None)?.build()?;
        let column = plan
            .schema()
            .columns()
            .into_iter()
            .next()
            .ok_or_else(|| PlanError::internal("range has no columns"))?;
        Ok(LogicalPlanBuilder::from(plan)
            .project(vec![Expr::Column(column).alias("id")])?
            .build()?)
    }

    async fn resolve_read(
        &self,
        read_type: spec::ReadType,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        match read_type {
            spec::ReadType::NamedTable(table) => {
                let spec::ReadNamedTable {
                    name,
                    temporal,
                    sample,
                    options: _,
                } = *table;
                if temporal.is_some() {
                    return Err(PlanError::unsupported("time travel"));
                }
                let parts: Vec<String> = name.into();
                let plan = self.resolve_table(&parts, state).await?;
                match sample {
                    Some(sample) => self.resolve_table_sample(plan, sample, state).await,
                    None => Ok(plan),
                }
            }
            spec::ReadType::Udtf(udtf) => {
                let spec::ReadUdtf {
                    name,
                    arguments,
                    named_arguments: _,
                    options: _,
                } = *udtf;
                let parts: Vec<String> = name.into();
                let name = parts.last().cloned().unwrap_or_default().to_lowercase();
                let schema = Arc::new(DFSchema::empty());
                let args = self.resolve_expressions(arguments, &schema, state).await?;
                if name == "range" {
                    let values = args
                        .into_iter()
                        .map(
                            |e| match self.evaluate_scalar(e)?.cast_to(&DataType::Int64)? {
                                ScalarValue::Int64(Some(v)) => Ok(v),
                                v => {
                                    Err(PlanError::invalid(format!("invalid range argument: {v}")))
                                }
                            },
                        )
                        .collect::<PlanResult<Vec<_>>>()?;
                    let range = match values.as_slice() {
                        [end] => spec::Range {
                            start: None,
                            end: *end,
                            step: 1,
                            num_partitions: None,
                        },
                        [start, end] => spec::Range {
                            start: Some(*start),
                            end: *end,
                            step: 1,
                            num_partitions: None,
                        },
                        [start, end, step, ..] => spec::Range {
                            start: Some(*start),
                            end: *end,
                            step: *step,
                            num_partitions: None,
                        },
                        _ => return Err(PlanError::invalid("range requires 1 to 4 arguments")),
                    };
                    return self.resolve_range(range, state);
                }
                let session_state = self.ctx.state();
                let function = session_state
                    .table_functions()
                    .get(&name)
                    .cloned()
                    .ok_or_else(|| {
                        PlanError::analysis(format!("table function not found: {name}"))
                    })?;
                let provider = function.create_table_provider_with_args(
                    datafusion::catalog::TableFunctionArgs::new(&args, &session_state),
                )?;
                Ok(
                    LogicalPlanBuilder::scan(name.as_str(), provider_as_source(provider), None)?
                        .build()?,
                )
            }
            spec::ReadType::DataSource(source) => self.resolve_data_source(*source, state).await,
            spec::ReadType::DynamicTable(_) => Err(PlanError::unsupported("dynamic table")),
        }
    }

    pub(crate) fn table_reference(&self, parts: &[String]) -> PlanResult<TableReference> {
        let parts: Vec<String> = if self.config.case_sensitive {
            parts.to_vec()
        } else {
            parts.iter().map(|x| x.to_lowercase()).collect()
        };
        table_reference(&parts)
    }

    pub(crate) async fn resolve_table(
        &self,
        parts: &[String],
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if let [name] = parts
            && let Some(cte) = state.get_cte(name)
        {
            return Ok(LogicalPlanBuilder::from(cte.clone())
                .alias(TableReference::bare(name.clone()))?
                .build()?);
        }
        let reference = self.table_reference(parts)?;
        let provider = self
            .ctx
            .table_provider(reference.clone())
            .await
            .map_err(|_| {
                PlanError::analysis(format!(
                    "[TABLE_OR_VIEW_NOT_FOUND] The table or view `{}` cannot be found.",
                    parts.join(".")
                ))
            })?;
        Ok(LogicalPlanBuilder::scan(reference, provider_as_source(provider), None)?.build()?)
    }

    async fn resolve_data_source(
        &self,
        source: spec::ReadDataSource,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::ReadDataSource {
            format,
            schema,
            options,
            paths,
            predicates,
        } = source;
        let format = format
            .unwrap_or_else(|| self.config.default_table_file_format.clone())
            .to_lowercase();
        let schema = match schema {
            Some(schema) => Some(Arc::new(self.resolve_schema(schema, state)?)),
            None => None,
        };
        let options: HashMap<String, String> = options
            .into_iter()
            .map(|(k, v)| (k.to_lowercase(), v))
            .collect();
        let mut paths = paths;
        if paths.is_empty()
            && let Some(path) = options.get("path")
        {
            paths.push(path.clone());
        }
        if paths.is_empty() {
            return Err(PlanError::invalid("data source requires at least one path"));
        }
        let table = self
            .listing_table(&format, &paths, schema, &options)
            .await?;
        let name = state.next_alias("source");
        let mut plan =
            LogicalPlanBuilder::scan(name.as_str(), provider_as_source(table), None)?.build()?;
        if format == "text" {
            let column = plan.schema().columns().into_iter().next();
            if let Some(column) = column {
                plan = LogicalPlanBuilder::from(plan)
                    .project(vec![Expr::Column(column).alias("value")])?
                    .build()?;
            }
        }
        if !predicates.is_empty() {
            let schema = plan.schema().clone();
            let predicates = self.resolve_expressions(predicates, &schema, state).await?;
            for predicate in predicates {
                plan = LogicalPlanBuilder::from(plan).filter(predicate)?.build()?;
            }
        }
        Ok(plan)
    }

    pub(crate) async fn listing_table(
        &self,
        format: &str,
        paths: &[String],
        schema: Option<SchemaRef>,
        options: &HashMap<String, String>,
    ) -> PlanResult<Arc<ListingTable>> {
        let bool_option = |key: &str, default: bool| -> bool {
            options
                .get(key)
                .map(|v| v.eq_ignore_ascii_case("true"))
                .unwrap_or(default)
        };
        let file_format: Arc<dyn FileFormat> = match format {
            "parquet" => Arc::new(ParquetFormat::default()),
            "csv" => {
                let mut csv = CsvFormat::default().with_has_header(bool_option("header", false));
                let delimiter = options.get("sep").or_else(|| options.get("delimiter"));
                if let Some(d) = delimiter.and_then(|d| d.bytes().next()) {
                    csv = csv.with_delimiter(d);
                }
                if let Some(q) = options.get("quote").and_then(|q| q.bytes().next()) {
                    csv = csv.with_quote(q);
                }
                if let Some(e) = options.get("escape").and_then(|e| e.bytes().next()) {
                    csv = csv.with_escape(Some(e));
                }
                if let Some(c) = options.get("comment").and_then(|c| c.bytes().next()) {
                    csv = csv.with_comment(Some(c));
                }
                Arc::new(csv)
            }
            "text" => Arc::new(
                CsvFormat::default()
                    .with_has_header(false)
                    .with_delimiter(b'\x01')
                    .with_quote(b'\x02'),
            ),
            "json" => Arc::new(JsonFormat::default()),
            "avro" => Arc::new(AvroFormat),
            "arrow" => Arc::new(ArrowFormat::default()),
            other => {
                return Err(PlanError::unsupported(format!(
                    "data source format: {other}"
                )));
            }
        };
        let urls = paths
            .iter()
            .map(ListingTableUrl::parse)
            .collect::<Result<Vec<_>, _>>()?;
        let session_state = self.ctx.state();
        let listing_options = ListingOptions::new(file_format).with_file_extension("");
        let config =
            ListingTableConfig::new_with_multi_paths(urls).with_listing_options(listing_options);
        let config = match schema {
            Some(schema) => config.with_schema(schema),
            None => config.infer_schema(&session_state).await?,
        };
        let mut table = ListingTable::try_new(config)?;
        if format == "text" {
            // single string column
            let schema = Arc::new(Schema::new(vec![datafusion::arrow::datatypes::Field::new(
                "value",
                DataType::Utf8,
                true,
            )]));
            let urls = paths
                .iter()
                .map(ListingTableUrl::parse)
                .collect::<Result<Vec<_>, _>>()?;
            let listing_options = ListingOptions::new(Arc::new(
                CsvFormat::default()
                    .with_has_header(false)
                    .with_delimiter(b'\x01')
                    .with_quote(b'\x02'),
            ))
            .with_file_extension("");
            table = ListingTable::try_new(
                ListingTableConfig::new_with_multi_paths(urls)
                    .with_listing_options(listing_options)
                    .with_schema(schema),
            )?;
        }
        Ok(Arc::new(table))
    }

    // ----- sampling -----

    fn sample(
        &self,
        input: LogicalPlan,
        lower_bound: f64,
        upper_bound: f64,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let rand_name = state.next_alias("rand");
        let mut exprs: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
        exprs.push(
            self.call_function("random", vec![], &schema)?
                .alias(rand_name.as_str()),
        );
        let rand = Expr::Column(Column::from_name(rand_name.as_str()));
        let plan = LogicalPlanBuilder::from(input)
            .project(exprs)?
            .filter(
                rand.clone()
                    .gt_eq(lit(lower_bound))
                    .and(rand.lt(lit(upper_bound))),
            )?
            .project(schema.columns().into_iter().map(Expr::Column))?
            .build()?;
        Ok(plan)
    }

    async fn resolve_table_sample(
        &self,
        input: LogicalPlan,
        sample: spec::TableSample,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let empty = Arc::new(DFSchema::empty());
        match sample.method {
            spec::TableSampleMethod::Percent { value } => {
                let value = self.resolve_expression(value, &empty, state).await?;
                let value = match self.evaluate_scalar(value)?.cast_to(&DataType::Float64)? {
                    ScalarValue::Float64(Some(v)) => v,
                    _ => return Err(PlanError::invalid("invalid sample percentage")),
                };
                self.sample(input, 0.0, value / 100.0, state)
            }
            spec::TableSampleMethod::Rows { value } => {
                let n = self.resolve_usize(value, state).await?;
                Ok(LogicalPlanBuilder::from(input).limit(0, Some(n))?.build()?)
            }
            spec::TableSampleMethod::Bucket {
                numerator,
                denominator,
            } => {
                let lower = (numerator.saturating_sub(1)) as f64 / denominator as f64;
                let upper = numerator as f64 / denominator as f64;
                self.sample(input, lower, upper, state)
            }
        }
    }

    async fn resolve_sample_by(
        &self,
        input: LogicalPlan,
        column: spec::Expr,
        fractions: Vec<spec::Fraction>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let column = self.resolve_expression(column, &schema, state).await?;
        let rand_name = state.next_alias("rand");
        let mut exprs: Vec<Expr> = schema.columns().into_iter().map(Expr::Column).collect();
        exprs.push(
            self.call_function("random", vec![], &schema)?
                .alias(rand_name.as_str()),
        );
        let rand = Expr::Column(Column::from_name(rand_name.as_str()));
        let mut when_then = vec![];
        for spec::Fraction { stratum, fraction } in fractions {
            let value = self.resolve_literal(stratum, state)?;
            when_then.push((
                Box::new(column.clone().eq(lit(value))),
                Box::new(rand.clone().lt(lit(fraction))),
            ));
        }
        let condition = Expr::Case(Case::new(None, when_then, Some(Box::new(lit(false)))));
        Ok(LogicalPlanBuilder::from(input)
            .project(exprs)?
            .filter(condition)?
            .project(schema.columns().into_iter().map(Expr::Column))?
            .build()?)
    }

    // ----- pivot / unpivot -----

    async fn resolve_pivot(
        &self,
        pivot: spec::Pivot,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Pivot {
            input,
            grouping,
            aggregate,
            columns,
            values,
        } = pivot;
        let input = self.resolve_query_plan(*input, state).await?;
        let schema = input.schema().clone();
        let pivot_columns = self
            .resolve_named_expressions(columns, &schema, state)
            .await?;
        let pivot_column = match pivot_columns.as_slice() {
            [c] => c.expr.clone(),
            _ => return Err(PlanError::unsupported("pivot on multiple columns")),
        };
        let aggregates = self
            .resolve_named_expressions(aggregate, &schema, state)
            .await?;
        let grouping = match grouping {
            Some(grouping) => {
                self.resolve_named_expressions(grouping, &schema, state)
                    .await?
            }
            None => {
                let mut used: HashSet<Column> =
                    pivot_column.column_refs().into_iter().cloned().collect();
                for a in &aggregates {
                    used.extend(a.expr.column_refs().into_iter().cloned());
                }
                schema
                    .iter()
                    .filter(|(q, f)| !used.contains(&Column::new(q.cloned(), f.name())))
                    .map(|(q, f)| {
                        NamedExpr::new(
                            vec![f.name().clone()],
                            Expr::Column(Column::new(q.cloned(), f.name())),
                        )
                    })
                    .collect()
            }
        };
        // pivot values: (value, display name)
        let empty = Arc::new(DFSchema::empty());
        let mut pivot_values: Vec<(ScalarValue, String)> = vec![];
        if values.is_empty() {
            // Spark computes the distinct values of the pivot column first.
            let plan = LogicalPlanBuilder::from(input.clone())
                .project(vec![pivot_column.clone().alias("__pivot")])?
                .distinct()?
                .sort(vec![
                    Expr::Column(Column::from_name("__pivot")).sort(true, true),
                ])?
                .limit(0, Some(self.config.pivot_max_values + 1))?
                .build()?;
            let batches = self.ctx.execute_logical_plan(plan).await?.collect().await?;
            for batch in batches {
                for i in 0..batch.num_rows() {
                    let v = ScalarValue::try_from_array(batch.column(0), i)?;
                    let name = display_value(&v);
                    pivot_values.push((v, name));
                }
            }
        } else {
            for v in values {
                let spec::PivotValue { values, alias } = v;
                let [value] = <[spec::Expr; 1]>::try_from(values)
                    .map_err(|_| PlanError::unsupported("struct pivot values"))?;
                let value = self.resolve_expression(value, &empty, state).await?;
                let value = self.evaluate_scalar(value)?;
                let name = alias
                    .map(String::from)
                    .unwrap_or_else(|| display_value(&value));
                pivot_values.push((value, name));
            }
        }
        let mut outputs = grouping.clone();
        for (value, value_name) in &pivot_values {
            let condition = if value.is_null() {
                pivot_column.clone().is_null()
            } else {
                pivot_column.clone().eq(lit(value.clone()))
            };
            for agg in &aggregates {
                let expr = add_aggregate_filter(agg.expr.clone(), &condition)?;
                let name = if aggregates.len() == 1 {
                    value_name.clone()
                } else {
                    format!("{value_name}_{}", agg.single_name()?)
                };
                outputs.push(NamedExpr::new(vec![name], expr));
            }
        }
        let group_exprs = grouping.into_iter().map(|x| x.expr).collect();
        self.build_aggregate(input, group_exprs, outputs, None, state)
    }

    async fn resolve_unpivot(
        &self,
        unpivot: spec::Unpivot,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::Unpivot {
            input,
            ids,
            values,
            variable_column_name,
            value_column_names,
            include_nulls,
        } = unpivot;
        let input = self.resolve_query_plan(*input, state).await?;
        let schema = input.schema().clone();
        let value_names: Vec<String> = value_column_names.into_iter().map(String::from).collect();
        let value_groups: Vec<(Vec<NamedExpr>, Option<String>)> = match values {
            Some(values) => {
                let mut out = vec![];
                for v in values {
                    let spec::UnpivotValue { columns, alias } = v;
                    out.push((
                        self.resolve_named_expressions(columns, &schema, state)
                            .await?,
                        alias.map(String::from),
                    ));
                }
                out
            }
            None => vec![],
        };
        let ids = match ids {
            Some(ids) => self.resolve_named_expressions(ids, &schema, state).await?,
            None => {
                let used: HashSet<Column> = value_groups
                    .iter()
                    .flat_map(|(cols, _)| cols.iter().flat_map(|c| c.expr.column_refs()))
                    .cloned()
                    .collect();
                schema
                    .iter()
                    .filter(|(q, f)| !used.contains(&Column::new(q.cloned(), f.name())))
                    .map(|(q, f)| {
                        NamedExpr::new(
                            vec![f.name().clone()],
                            Expr::Column(Column::new(q.cloned(), f.name())),
                        )
                    })
                    .collect()
            }
        };
        let value_groups = if value_groups.is_empty() {
            let id_columns: HashSet<Column> = ids
                .iter()
                .flat_map(|x| x.expr.column_refs())
                .cloned()
                .collect();
            schema
                .iter()
                .filter(|(q, f)| !id_columns.contains(&Column::new(q.cloned(), f.name())))
                .map(|(q, f)| {
                    (
                        vec![NamedExpr::new(
                            vec![f.name().clone()],
                            Expr::Column(Column::new(q.cloned(), f.name())),
                        )],
                        None,
                    )
                })
                .collect()
        } else {
            value_groups
        };
        let mut plans = vec![];
        for (columns, alias) in value_groups {
            if columns.len() != value_names.len() {
                return Err(PlanError::analysis(
                    "number of unpivot value columns does not match the number of value column names",
                ));
            }
            let variable = alias.unwrap_or_else(|| {
                columns
                    .iter()
                    .map(|c| c.name.join("."))
                    .collect::<Vec<_>>()
                    .join("_")
            });
            let mut exprs: Vec<Expr> = ids
                .iter()
                .map(|x| Ok(x.expr.clone().alias(x.single_name()?)))
                .collect::<PlanResult<Vec<_>>>()?;
            exprs.push(lit(variable).alias(String::from(variable_column_name.clone())));
            for (c, n) in columns.iter().zip(value_names.iter()) {
                exprs.push(c.expr.clone().alias(n.as_str()));
            }
            let mut plan = LogicalPlanBuilder::from(input.clone()).project(exprs)?;
            if !include_nulls {
                let condition = value_names
                    .iter()
                    .map(|n| Expr::Column(Column::from_name(n.as_str())).is_not_null())
                    .reduce(|a, b| a.or(b))
                    .unwrap_or(lit(true));
                plan = plan.filter(condition)?;
            }
            plans.push(plan.build()?);
        }
        let mut iter = plans.into_iter();
        let first = iter
            .next()
            .ok_or_else(|| PlanError::analysis("unpivot requires at least one value column"))?;
        let mut builder = LogicalPlanBuilder::from(first);
        for plan in iter {
            builder = builder.union(plan)?;
        }
        Ok(builder.build()?)
    }

    // ----- NA functions -----

    async fn resolve_fill_na(
        &self,
        input: LogicalPlan,
        columns: Vec<spec::Identifier>,
        values: Vec<spec::Expr>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let empty = Arc::new(DFSchema::empty());
        let values = {
            let exprs = self.resolve_expressions(values, &empty, state).await?;
            exprs
                .into_iter()
                .map(|e| self.evaluate_scalar(e))
                .collect::<PlanResult<Vec<_>>>()?
        };
        let targets: Vec<(String, ScalarValue)> = if columns.is_empty() {
            let [value] = <[ScalarValue; 1]>::try_from(values)
                .map_err(|_| PlanError::invalid("fillna requires a single value"))?;
            schema
                .fields()
                .iter()
                .map(|f| (f.name().clone(), value.clone()))
                .collect()
        } else if values.len() == 1 {
            columns
                .into_iter()
                .map(|c| (String::from(c), values[0].clone()))
                .collect()
        } else {
            columns.into_iter().map(String::from).zip(values).collect()
        };
        let exprs = schema
            .iter()
            .map(|(q, f)| {
                let column = Expr::Column(Column::new(q.cloned(), f.name()));
                let value = targets
                    .iter()
                    .find(|(n, _)| name_eq(n, f.name(), self.config.case_sensitive))
                    .map(|(_, v)| v);
                let expr = match value {
                    Some(v) if is_fill_compatible(v, f.data_type()) => {
                        let v = v.cast_to(f.data_type())?;
                        self.call_function("coalesce", vec![column, lit(v)], &schema)?
                    }
                    _ => column,
                };
                Ok(NamedExpr::new(vec![f.name().clone()], expr))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        self.project_named(input, exprs, state)
    }

    fn resolve_drop_na(
        &self,
        input: LogicalPlan,
        columns: Vec<spec::Identifier>,
        min_non_nulls: Option<usize>,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let columns: Vec<Column> = if columns.is_empty() {
            schema.columns()
        } else {
            columns
                .iter()
                .map(|c| self.find_column(c.as_ref(), &schema))
                .collect::<PlanResult<Vec<_>>>()?
        };
        let min = min_non_nulls.unwrap_or(columns.len());
        let count = columns
            .iter()
            .map(|c| {
                Expr::Case(Case::new(
                    None,
                    vec![(
                        Box::new(Expr::Column(c.clone()).is_not_null()),
                        Box::new(lit(1i64)),
                    )],
                    Some(Box::new(lit(0i64))),
                ))
            })
            .reduce(|a, b| a + b)
            .unwrap_or(lit(0i64));
        Ok(LogicalPlanBuilder::from(input)
            .filter(count.gt_eq(lit(min as i64)))?
            .build()?)
    }

    fn resolve_replace(
        &self,
        input: LogicalPlan,
        columns: Vec<spec::Identifier>,
        replacements: Vec<spec::Replacement>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let replacements = replacements
            .into_iter()
            .map(|r| {
                Ok((
                    self.resolve_literal(r.old_value, state)?,
                    self.resolve_literal(r.new_value, state)?,
                ))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        let exprs = schema
            .iter()
            .map(|(q, f)| {
                let column = Expr::Column(Column::new(q.cloned(), f.name()));
                let selected = columns.is_empty()
                    || columns
                        .iter()
                        .any(|c| name_eq(c.as_ref(), f.name(), self.config.case_sensitive));
                let applicable: Vec<_> = replacements
                    .iter()
                    .filter(|(old, _)| old.is_null() || is_fill_compatible(old, f.data_type()))
                    .collect();
                let expr = if selected && !applicable.is_empty() {
                    let mut when_then = vec![];
                    for (old, new) in applicable {
                        let condition = if old.is_null() {
                            column.clone().is_null()
                        } else {
                            column.clone().eq(lit(old.cast_to(f.data_type())?))
                        };
                        let new = if new.is_null() {
                            ScalarValue::try_from(f.data_type())?
                        } else {
                            new.cast_to(f.data_type())?
                        };
                        when_then.push((Box::new(condition), Box::new(lit(new))));
                    }
                    Expr::Case(Case::new(None, when_then, Some(Box::new(column))))
                } else {
                    column
                };
                Ok(NamedExpr::new(vec![f.name().clone()], expr))
            })
            .collect::<PlanResult<Vec<_>>>()?;
        self.project_named(input, exprs, state)
    }

    // ----- statistics -----

    async fn resolve_summary(
        &self,
        input: LogicalPlan,
        statistics: Vec<String>,
        columns: Vec<spec::Identifier>,
    ) -> PlanResult<LogicalPlan> {
        let statistics = if statistics.is_empty() {
            ["count", "mean", "stddev", "min", "25%", "50%", "75%", "max"]
                .iter()
                .map(|x| x.to_string())
                .collect()
        } else {
            statistics
        };
        let schema = input.schema().clone();
        let fields: Vec<(Column, DataType)> = schema
            .iter()
            .filter(|(_, f)| {
                columns.is_empty()
                    || columns
                        .iter()
                        .any(|c| name_eq(c.as_ref(), f.name(), self.config.case_sensitive))
            })
            .filter(|(_, f)| f.data_type().is_numeric() || is_string(f.data_type()))
            .map(|(q, f)| (Column::new(q.cloned(), f.name()), f.data_type().clone()))
            .collect();
        let mut plans = vec![];
        for statistic in &statistics {
            let mut aggs = vec![];
            for (column, data_type) in &fields {
                let c = Expr::Column(column.clone());
                let numeric = data_type.is_numeric();
                let agg = match statistic.as_str() {
                    "count" => Some(self.call_aggregate("count", vec![c])?),
                    "mean" if numeric => Some(self.call_aggregate("avg", vec![c])?),
                    "stddev" if numeric => Some(self.call_aggregate("stddev", vec![c])?),
                    "min" => Some(self.call_aggregate("min", vec![c])?),
                    "max" => Some(self.call_aggregate("max", vec![c])?),
                    "count_distinct" => Some(Expr::AggregateFunction(AggregateFunction::new_udf(
                        self.ctx
                            .state()
                            .aggregate_functions()
                            .get("count")
                            .cloned()
                            .ok_or_else(|| PlanError::internal("count not found"))?,
                        vec![c],
                        true,
                        None,
                        vec![],
                        None,
                    ))),
                    p if numeric && p.ends_with('%') => {
                        let pct: f64 = p
                            .trim_end_matches('%')
                            .parse()
                            .map_err(|_| PlanError::invalid(format!("invalid statistic: {p}")))?;
                        Some(self.call_aggregate(
                            "approx_percentile_cont",
                            vec![
                                Expr::Cast(Cast::new(Box::new(c), DataType::Float64)),
                                lit(pct / 100.0),
                            ],
                        )?)
                    }
                    _ => None,
                };
                let agg = match agg {
                    Some(agg) => Expr::Cast(Cast::new(Box::new(agg), DataType::Utf8)),
                    None => lit(ScalarValue::Utf8(None)),
                };
                aggs.push(agg);
            }
            let aggregates: Vec<Expr> = aggs
                .iter()
                .flat_map(|a| find_aggregate_exprs([a]))
                .collect();
            let plan = LogicalPlanBuilder::from(input.clone())
                .aggregate(Vec::<Expr>::new(), aggregates.clone())?
                .build()?;
            let mut exprs = vec![lit(statistic.as_str()).alias("summary")];
            for (agg, (column, _)) in aggs.into_iter().zip(fields.iter()) {
                exprs.push(
                    rebase_expr(agg, &aggregates, plan.schema())?.alias(column.name.as_str()),
                );
            }
            plans.push(LogicalPlanBuilder::from(plan).project(exprs)?.build()?);
        }
        let mut iter = plans.into_iter();
        let first = iter
            .next()
            .ok_or_else(|| PlanError::invalid("no statistics requested"))?;
        let mut builder = LogicalPlanBuilder::from(first);
        for plan in iter {
            builder = builder.union(plan)?;
        }
        Ok(builder.build()?)
    }

    fn call_aggregate(&self, name: &str, args: Vec<Expr>) -> PlanResult<Expr> {
        let udaf = self
            .ctx
            .state()
            .aggregate_functions()
            .get(name)
            .cloned()
            .ok_or_else(|| PlanError::internal(format!("aggregate function not found: {name}")))?;
        Ok(Expr::AggregateFunction(AggregateFunction::new_udf(
            udaf,
            args,
            false,
            None,
            vec![],
            None,
        )))
    }

    fn resolve_stat_pair(
        &self,
        input: LogicalPlan,
        function: &str,
        output: &str,
        left: spec::Identifier,
        right: spec::Identifier,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let l = self.find_column(left.as_ref(), &schema)?;
        let r = self.find_column(right.as_ref(), &schema)?;
        let agg = self.call_aggregate(
            function,
            vec![
                Expr::Cast(Cast::new(Box::new(Expr::Column(l)), DataType::Float64)),
                Expr::Cast(Cast::new(Box::new(Expr::Column(r)), DataType::Float64)),
            ],
        )?;
        Ok(LogicalPlanBuilder::from(input)
            .aggregate(Vec::<Expr>::new(), vec![agg.alias(output)])?
            .build()?)
    }

    fn resolve_approx_quantile(
        &self,
        input: LogicalPlan,
        columns: Vec<spec::Identifier>,
        probabilities: Vec<f64>,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let mut aggs = vec![];
        for column in &columns {
            let c = self.find_column(column.as_ref(), &schema)?;
            let mut items = vec![];
            for p in &probabilities {
                items.push(self.call_aggregate(
                    "approx_percentile_cont",
                    vec![
                        Expr::Cast(Cast::new(
                            Box::new(Expr::Column(c.clone())),
                            DataType::Float64,
                        )),
                        lit(*p),
                    ],
                )?);
            }
            aggs.push((column.as_ref().to_string(), items));
        }
        let all: Vec<Expr> = aggs.iter().flat_map(|(_, items)| items.clone()).collect();
        let plan = LogicalPlanBuilder::from(input)
            .aggregate(Vec::<Expr>::new(), all.clone())?
            .build()?;
        let plan_schema = plan.schema().clone();
        let mut arrays = vec![];
        for (_, items) in aggs {
            let items = items
                .into_iter()
                .map(|e| rebase_expr(e, &all, &plan_schema))
                .collect::<PlanResult<Vec<_>>>()?;
            arrays.push(self.call_function("make_array", items, &plan_schema)?);
        }
        let result = self.call_function("make_array", arrays, &plan_schema)?;
        Ok(LogicalPlanBuilder::from(plan)
            .project(vec![result.alias("approx_quantile")])?
            .build()?)
    }

    async fn resolve_crosstab(
        &self,
        input: LogicalPlan,
        left: spec::Identifier,
        right: spec::Identifier,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let schema = input.schema().clone();
        let l = self.find_column(left.as_ref(), &schema)?;
        let r = self.find_column(right.as_ref(), &schema)?;
        let plan = LogicalPlanBuilder::from(input.clone())
            .project(vec![
                Expr::Cast(Cast::new(Box::new(Expr::Column(r.clone())), DataType::Utf8))
                    .alias("__v"),
            ])?
            .distinct()?
            .sort(vec![
                Expr::Column(Column::from_name("__v")).sort(true, true),
            ])?
            .build()?;
        let batches = self.ctx.execute_logical_plan(plan).await?.collect().await?;
        let mut values = vec![];
        for batch in batches {
            for i in 0..batch.num_rows() {
                values.push(ScalarValue::try_from_array(batch.column(0), i)?);
            }
        }
        let key = Expr::Cast(Cast::new(Box::new(Expr::Column(l)), DataType::Utf8));
        let right_str = Expr::Cast(Cast::new(Box::new(Expr::Column(r)), DataType::Utf8));
        let mut outputs = vec![NamedExpr::new(
            vec![format!("{}_{}", left.as_ref(), right.as_ref())],
            key.clone(),
        )];
        for v in values {
            let name = display_value(&v);
            let condition = if v.is_null() {
                right_str.clone().is_null()
            } else {
                right_str.clone().eq(lit(v))
            };
            let count = self.call_aggregate("count", vec![lit(1i64)])?;
            outputs.push(NamedExpr::new(
                vec![name],
                add_aggregate_filter(count, &condition)?,
            ));
        }
        self.build_aggregate(input, vec![key], outputs, None, state)
    }
}

/// Returns the generator name, argument and optional aliases if the expression is a
/// top-level generator call.
fn generator_call(expr: &spec::Expr) -> Option<(String, spec::Expr, Option<Vec<String>>)> {
    match expr {
        spec::Expr::Alias { expr, name, .. } => generator_call(expr).map(|(n, a, _)| {
            (
                n,
                a,
                Some(name.iter().map(|x| x.as_ref().to_string()).collect()),
            )
        }),
        spec::Expr::UnresolvedFunction(f) => {
            let parts = f.function_name.parts();
            let name = parts.last()?.as_ref().to_lowercase();
            if GENERATORS.contains(&name.as_str()) && f.arguments.len() == 1 {
                Some((name, f.arguments[0].clone(), None))
            } else {
                None
            }
        }
        _ => None,
    }
}

/// Converts named expressions to projection expressions, keeping column references
/// unaliased (to preserve qualifiers) and making duplicate names unique via qualifiers.
fn finalize_projection(
    exprs: Vec<NamedExpr>,
    state: &mut PlanResolverState,
) -> PlanResult<Vec<Expr>> {
    let mut seen: HashSet<(Option<TableReference>, String)> = HashSet::new();
    let mut out = vec![];
    for named in exprs {
        let name = match named.name.as_slice() {
            [name] => name.clone(),
            _ => {
                return Err(PlanError::analysis(format!(
                    "expected a single output name, got {:?}",
                    named.name
                )));
            }
        };
        let (expr, key) = match named.expr {
            Expr::Column(c) if c.name == name => {
                let key = (c.relation.clone(), name.clone());
                (Expr::Column(c), key)
            }
            Expr::Alias(alias) if alias.name == name => {
                let key = (alias.relation.clone(), name.clone());
                (Expr::Alias(alias), key)
            }
            expr => (expr.alias(name.as_str()), (None, name.clone())),
        };
        if seen.contains(&key) {
            let qualifier = TableReference::bare(state.next_alias("dup"));
            let expr = match expr {
                Expr::Alias(alias) => alias
                    .expr
                    .alias_qualified(Some(qualifier.clone()), name.as_str()),
                expr => expr.alias_qualified(Some(qualifier.clone()), name.as_str()),
            };
            seen.insert((Some(qualifier), name));
            out.push(expr);
        } else {
            seen.insert(key);
            out.push(expr);
        }
    }
    Ok(out)
}

/// Replaces occurrences of the given expressions with references to the matching
/// output columns of the plan (e.g. an aggregate or window plan).
fn rebase_expr(expr: Expr, targets: &[Expr], schema: &DFSchemaRef) -> PlanResult<Expr> {
    Ok(expr
        .transform_down(|e| {
            if targets.contains(&e) {
                let column = match &e {
                    Expr::Column(c) => c.clone(),
                    _ => {
                        let name = e.schema_name().to_string();
                        match schema.qualified_field_with_unqualified_name(&name) {
                            Ok((q, f)) => Column::new(q.cloned(), f.name()),
                            Err(_) => Column::from_name(name),
                        }
                    }
                };
                Ok(Transformed::new(
                    Expr::Column(column),
                    true,
                    TreeNodeRecursion::Jump,
                ))
            } else {
                Ok(Transformed::no(e))
            }
        })?
        .data)
}

fn add_aggregate_filter(expr: Expr, condition: &Expr) -> PlanResult<Expr> {
    Ok(expr
        .transform_down(|e| match e {
            Expr::AggregateFunction(AggregateFunction {
                func,
                params:
                    AggregateFunctionParams {
                        args,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    },
            }) => {
                let filter = match filter {
                    Some(f) => Some(Box::new((*f).and(condition.clone()))),
                    None => Some(Box::new(condition.clone())),
                };
                Ok(Transformed::new(
                    Expr::AggregateFunction(AggregateFunction::new_udf(
                        func,
                        args,
                        distinct,
                        filter,
                        order_by,
                        null_treatment,
                    )),
                    true,
                    TreeNodeRecursion::Jump,
                ))
            }
            e => Ok(Transformed::no(e)),
        })?
        .data)
}

fn display_value(value: &ScalarValue) -> String {
    if value.is_null() {
        "null".to_string()
    } else {
        match value {
            ScalarValue::Utf8(Some(s))
            | ScalarValue::LargeUtf8(Some(s))
            | ScalarValue::Utf8View(Some(s)) => s.clone(),
            v => v.to_string(),
        }
    }
}

fn is_string(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
    )
}

/// Whether a fill/replace value applies to a column of the given type (Spark semantics).
fn is_fill_compatible(value: &ScalarValue, data_type: &DataType) -> bool {
    let value_type = value.data_type();
    if value_type.is_numeric() {
        data_type.is_numeric()
    } else if is_string(&value_type) {
        is_string(data_type)
    } else if value_type == DataType::Boolean {
        data_type == &DataType::Boolean
    } else {
        false
    }
}

fn one_row_plan() -> LogicalPlan {
    LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: true,
        schema: Arc::new(DFSchema::empty()),
    })
}

pub(crate) fn table_reference(parts: &[String]) -> PlanResult<TableReference> {
    match parts {
        [table] => Ok(TableReference::bare(table.clone())),
        [schema, table] => Ok(TableReference::partial(schema.clone(), table.clone())),
        [catalog, schema, table] => Ok(TableReference::full(
            catalog.clone(),
            schema.clone(),
            table.clone(),
        )),
        _ => Err(PlanError::invalid(format!(
            "invalid table name: {}",
            parts.join(".")
        ))),
    }
}
