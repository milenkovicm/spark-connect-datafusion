//! Resolves [`spec::Expr`] into DataFusion [`Expr`] together with Spark-compatible
//! display names.
use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::arrow::datatypes::{DataType, Field};
use datafusion::common::{Column, DFSchema, DFSchemaRef, ScalarValue, TableReference};
use datafusion::functions::core::expr_fn::{get_field, named_struct};
use datafusion::functions_nested::expr_fn::array_element;
use datafusion::logical_expr::expr::{
    AggregateFunction, AggregateFunctionParams, InList, Like, WindowFunction, WindowFunctionParams,
};
use datafusion::logical_expr::expr_fn::{
    exists, in_subquery, not_exists, not_in_subquery, scalar_subquery,
};
use datafusion::logical_expr::{
    Between, Cast, Expr, ExprFunctionExt, ExprSchemable, GroupingSet, SortExpr, TryCast,
    WindowFrame, WindowFrameBound, WindowFrameUnits, WindowFunctionDefinition, lit,
};

use crate::resolver::PlanResolver;
use crate::resolver::error::{PlanError, PlanResult};
use crate::resolver::formatter::PlanFormatter;
use crate::resolver::state::PlanResolverState;
use crate::spec;

/// A resolved expression with its Spark display name.
/// The name has multiple parts only for multi-alias expressions (e.g. `explode(map) AS (k, v)`).
#[derive(Debug, Clone)]
pub(crate) struct NamedExpr {
    pub name: Vec<String>,
    pub expr: Expr,
}

impl NamedExpr {
    pub fn new(name: Vec<String>, expr: Expr) -> Self {
        Self { name, expr }
    }

    pub fn single_name(&self) -> PlanResult<String> {
        match self.name.as_slice() {
            [name] => Ok(name.clone()),
            _ => Err(PlanError::invalid(format!(
                "expected a single name for expression, got: {:?}",
                self.name
            ))),
        }
    }
}

pub(crate) fn name_eq(a: &str, b: &str, case_sensitive: bool) -> bool {
    if case_sensitive {
        a == b
    } else {
        a.eq_ignore_ascii_case(b)
    }
}

/// Returns whether the qualifier ends with the given name parts.
fn qualifier_matches(qualifier: &TableReference, parts: &[String], case_sensitive: bool) -> bool {
    let q: Vec<&str> = match qualifier {
        TableReference::Bare { table } => vec![table.as_ref()],
        TableReference::Partial { schema, table } => vec![schema.as_ref(), table.as_ref()],
        TableReference::Full {
            catalog,
            schema,
            table,
        } => vec![catalog.as_ref(), schema.as_ref(), table.as_ref()],
    };
    if parts.len() > q.len() {
        return false;
    }
    q[q.len() - parts.len()..]
        .iter()
        .zip(parts.iter())
        .all(|(a, b)| name_eq(a, b, case_sensitive))
}

impl PlanResolver<'_> {
    pub(crate) async fn resolve_expression(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Expr> {
        Ok(self
            .resolve_named_expression(expr, schema, state)
            .await?
            .expr)
    }

    pub(crate) async fn resolve_expressions(
        &self,
        exprs: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<Expr>> {
        let mut out = Vec::with_capacity(exprs.len());
        for expr in exprs {
            out.push(self.resolve_expression(expr, schema, state).await?);
        }
        Ok(out)
    }

    pub(crate) async fn resolve_named_expressions(
        &self,
        exprs: Vec<spec::Expr>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<NamedExpr>> {
        let mut out = Vec::with_capacity(exprs.len());
        for expr in exprs {
            out.push(self.resolve_named_expression(expr, schema, state).await?);
        }
        Ok(out)
    }

    pub(crate) async fn resolve_sort_orders(
        &self,
        orders: Vec<spec::SortOrder>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<Vec<SortExpr>> {
        let mut out = Vec::with_capacity(orders.len());
        for order in orders {
            out.push(self.resolve_sort_order(order, schema, state).await?);
        }
        Ok(out)
    }

    pub(crate) async fn resolve_sort_order(
        &self,
        order: spec::SortOrder,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<SortExpr> {
        let spec::SortOrder {
            child,
            direction,
            null_ordering,
        } = order;
        let expr = self.resolve_expression(*child, schema, state).await?;
        let asc = !matches!(direction, spec::SortDirection::Descending);
        // Spark sorts nulls first in ascending order and nulls last in descending order.
        let nulls_first = match null_ordering {
            spec::NullOrdering::NullsFirst => true,
            spec::NullOrdering::NullsLast => false,
            spec::NullOrdering::Unspecified => asc,
        };
        Ok(SortExpr::new(expr, asc, nulls_first))
    }

    fn literal_display(&self, value: &ScalarValue) -> PlanResult<String> {
        Ok(self
            .formatter()
            .literal_to_string(value, &self.config.session_timezone)?)
    }

    pub(crate) fn resolve_literal_expr(
        &self,
        literal: spec::Literal,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let value = self.resolve_literal(literal, state)?;
        let name = self.literal_display(&value)?;
        Ok(NamedExpr::new(vec![name], lit(value)))
    }

    /// Finds the column (and nested field path) referred to by a multi-part name.
    pub(crate) fn find_attribute(
        &self,
        name: &[String],
        plan_id: Option<i64>,
        schema: &DFSchema,
        state: &PlanResolverState,
    ) -> PlanResult<Option<(Column, Field, Vec<String>)>> {
        let case_sensitive = self.config.case_sensitive;
        let plan_columns = plan_id.and_then(|id| state.get_plan_id_columns(id));
        let max_qualifier = name.len().saturating_sub(1).min(3);
        for filter_by_plan in [true, false] {
            if filter_by_plan && plan_columns.is_none() {
                continue;
            }
            for k in (0..=max_qualifier).rev() {
                let mut candidates = vec![];
                for (qualifier, field) in schema.iter() {
                    if !name_eq(field.name(), &name[k], case_sensitive) {
                        continue;
                    }
                    if k > 0 {
                        match qualifier {
                            Some(q) if qualifier_matches(q, &name[..k], case_sensitive) => {}
                            _ => continue,
                        }
                    }
                    let column = Column::new(qualifier.cloned(), field.name());
                    if filter_by_plan
                        && let Some(columns) = plan_columns
                        && !columns.contains(&column)
                    {
                        continue;
                    }
                    candidates.push((column, field.as_ref().clone()));
                }
                match candidates.len() {
                    0 => continue,
                    1 => {
                        let (column, field) = candidates.remove(0);
                        return Ok(Some((column, field, name[k + 1..].to_vec())));
                    }
                    _ => {
                        return Err(PlanError::analysis(format!(
                            "[AMBIGUOUS_REFERENCE] Reference `{}` is ambiguous, could be: [{}].",
                            name.join("."),
                            candidates
                                .iter()
                                .map(|(c, _)| format!("`{}`", c.flat_name()))
                                .collect::<Vec<_>>()
                                .join(", ")
                        )));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Accesses nested struct fields (case-insensitively).
    fn resolve_nested_fields(
        &self,
        mut expr: Expr,
        mut data_type: DataType,
        path: &[String],
    ) -> PlanResult<Expr> {
        for part in path {
            match &data_type {
                DataType::Struct(fields) => {
                    let field = fields
                        .iter()
                        .find(|f| name_eq(f.name(), part, self.config.case_sensitive))
                        .ok_or_else(|| {
                            PlanError::analysis(format!("cannot find struct field: {part}"))
                        })?;
                    expr = get_field(expr, field.name().as_str());
                    data_type = field.data_type().clone();
                }
                DataType::Map(_, _) => {
                    expr = get_field(expr, part.as_str());
                    data_type = DataType::Null;
                }
                _ => {
                    return Err(PlanError::analysis(format!(
                        "cannot extract field {part} from type {data_type}"
                    )));
                }
            }
        }
        Ok(expr)
    }

    fn resolve_attribute(
        &self,
        name: spec::ObjectName,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let parts: Vec<String> = name.into();
        let display = parts.last().cloned().unwrap_or_default();
        if let Some((head, rest)) = parts.split_first()
            && let Some(var) = state.find_lambda_variable(head)
        {
            let mut expr = Expr::LambdaVariable(
                datafusion::logical_expr::expr::LambdaVariable::new(var.clone(), None),
            );
            for part in rest {
                expr = get_field(expr, part.as_str());
            }
            return Ok(NamedExpr::new(vec![display], expr));
        }
        if let Some((column, field, path)) = self.find_attribute(&parts, plan_id, schema, state)? {
            let expr = Expr::Column(column);
            let expr = self.resolve_nested_fields(expr, field.data_type().clone(), &path)?;
            return Ok(NamedExpr::new(vec![display], expr));
        }
        // correlated reference to an outer query
        for outer in state.outer_schemas().iter().rev() {
            if let Some((column, field, path)) = self.find_attribute(&parts, None, outer, state)? {
                let expr = Expr::OuterReferenceColumn(Arc::new(field.clone()), column);
                let expr = self.resolve_nested_fields(expr, field.data_type().clone(), &path)?;
                return Ok(NamedExpr::new(vec![display], expr));
            }
        }
        let available = schema
            .fields()
            .iter()
            .map(|f| format!("`{}`", f.name()))
            .collect::<Vec<_>>()
            .join(", ");
        Err(PlanError::analysis(format!(
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `{}` cannot be resolved. Did you mean one of the following? [{available}].",
            parts.join(".")
        )))
    }

    /// Expands a `*` or `t.*` against the schema.
    pub(crate) fn expand_star(
        &self,
        target: Option<spec::ObjectName>,
        plan_id: Option<i64>,
        options: &spec::WildcardOptions,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<NamedExpr>> {
        let case_sensitive = self.config.case_sensitive;
        let plan_columns = plan_id.and_then(|id| state.get_plan_id_columns(id));
        let target: Option<Vec<String>> = target.map(|x| x.into());
        let excluded: Vec<String> = options
            .exclude_columns
            .iter()
            .chain(options.except_columns.iter())
            .flatten()
            .map(|x| x.as_ref().to_string())
            .collect();
        let mut out = vec![];
        let mut found_target = target.is_none();
        for (qualifier, field) in schema.iter() {
            let column = Column::new(qualifier.cloned(), field.name());
            if let Some(columns) = plan_columns
                && !columns.contains(&column)
            {
                continue;
            }
            if let Some(target) = &target {
                match qualifier {
                    Some(q) if qualifier_matches(q, target, case_sensitive) => {
                        found_target = true;
                    }
                    _ => continue,
                }
            }
            if excluded
                .iter()
                .any(|x| name_eq(x, field.name(), case_sensitive))
            {
                continue;
            }
            out.push(NamedExpr::new(
                vec![field.name().to_string()],
                Expr::Column(column),
            ));
        }
        if !found_target && out.is_empty() {
            // `struct_col.*` expands the fields of a struct column
            if let Some(target) = &target
                && let Some((column, field, path)) =
                    self.find_attribute(target, None, schema, state)?
            {
                let base = self.resolve_nested_fields(
                    Expr::Column(column),
                    field.data_type().clone(),
                    &path,
                )?;
                let data_type = base.get_type(schema)?;
                if let DataType::Struct(fields) = data_type {
                    return Ok(fields
                        .iter()
                        .map(|f| {
                            NamedExpr::new(
                                vec![f.name().to_string()],
                                get_field(base.clone(), f.name().as_str()),
                            )
                        })
                        .collect());
                }
            }
            return Err(PlanError::analysis(format!(
                "cannot resolve star expansion for target: {target:?}"
            )));
        }
        Ok(out)
    }

    #[async_recursion]
    pub(crate) async fn resolve_named_expression(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        use spec::Expr as E;
        match expr {
            E::Literal(literal) => self.resolve_literal_expr(literal, state),
            E::UnresolvedAttribute {
                name,
                plan_id,
                is_metadata_column: _,
            } => self.resolve_attribute(name, plan_id, schema, state),
            E::UnresolvedFunction(function) => {
                self.resolve_unresolved_function(function, schema, state)
                    .await
            }
            E::CallFunction {
                function_name,
                arguments,
            } => {
                let function = spec::UnresolvedFunction {
                    function_name,
                    arguments,
                    named_arguments: vec![],
                    is_distinct: false,
                    is_user_defined_function: false,
                    is_internal: None,
                    ignore_nulls: None,
                    filter: None,
                    order_by: None,
                };
                self.resolve_unresolved_function(function, schema, state)
                    .await
            }
            E::UnresolvedStar {
                target,
                plan_id,
                wildcard_options,
            } => {
                // A star outside of a projection is only valid as a function argument;
                // it is handled there. Here we produce a struct of all columns.
                let exprs = self.expand_star(target, plan_id, &wildcard_options, schema, state)?;
                let args = exprs
                    .into_iter()
                    .flat_map(|e| [lit(e.name.join(".")), e.expr])
                    .collect();
                Ok(NamedExpr::new(vec!["*".to_string()], named_struct(args)))
            }
            E::Alias {
                expr,
                name,
                metadata: _,
            } => {
                let inner = self.resolve_named_expression(*expr, schema, state).await?;
                Ok(NamedExpr::new(
                    name.into_iter().map(String::from).collect(),
                    inner.expr,
                ))
            }
            E::Cast {
                expr,
                cast_to_type,
                rename,
                is_try,
            } => {
                let inner = self.resolve_named_expression(*expr, schema, state).await?;
                let data_type = self.resolve_data_type(&cast_to_type, state)?;
                let name = if rename {
                    let type_name = self.formatter().data_type_to_simple_string(&data_type)?;
                    format!(
                        "{}({} AS {})",
                        if is_try { "TRY_CAST" } else { "CAST" },
                        inner.single_name()?,
                        type_name.to_uppercase()
                    )
                } else {
                    inner.single_name()?
                };
                let expr = if is_try {
                    Expr::TryCast(TryCast::new(Box::new(inner.expr), data_type))
                } else {
                    Expr::Cast(Cast::new(Box::new(inner.expr), data_type))
                };
                Ok(NamedExpr::new(vec![name], expr))
            }
            E::UnresolvedRegex { col_name, plan_id } => {
                let exprs = self.expand_regex(&col_name, plan_id, schema, state)?;
                match <[NamedExpr; 1]>::try_from(exprs) {
                    Ok([e]) => Ok(e),
                    Err(_) => Err(PlanError::unsupported(
                        "regex column reference that matches multiple columns outside of projection",
                    )),
                }
            }
            E::SortOrder(order) => {
                let name = {
                    let child = self
                        .resolve_named_expression((*order.child).clone(), schema, state)
                        .await?;
                    let direction = match order.direction {
                        spec::SortDirection::Descending => "DESC",
                        _ => "ASC",
                    };
                    let nulls = match (&order.direction, &order.null_ordering) {
                        (_, spec::NullOrdering::NullsFirst) => "NULLS FIRST",
                        (_, spec::NullOrdering::NullsLast) => "NULLS LAST",
                        (spec::SortDirection::Descending, _) => "NULLS LAST",
                        _ => "NULLS FIRST",
                    };
                    format!("{} {direction} {nulls}", child.single_name()?)
                };
                let sort = self.resolve_sort_order(order, schema, state).await?;
                // Sort orders are only meaningful in sort contexts; return the child expression.
                Ok(NamedExpr::new(vec![name], sort.expr))
            }
            E::Window {
                window_function,
                window,
            } => {
                self.resolve_window_expression(*window_function, window, schema, state)
                    .await
            }
            E::UnresolvedExtractValue { child, extraction } => {
                let child = self.resolve_named_expression(*child, schema, state).await?;
                let extraction_name = match extraction.as_ref() {
                    spec::Expr::Literal(spec::Literal::Utf8 { value: Some(v) }) => Some(v.clone()),
                    _ => None,
                };
                let key = self
                    .resolve_named_expression(*extraction, schema, state)
                    .await?;
                let data_type = child.expr.get_type(schema)?;
                let child_name = child.single_name()?;
                let key_name = key.single_name()?;
                let (expr, name) = match (&data_type, &extraction_name) {
                    (DataType::Struct(fields), Some(field_name)) => {
                        let field = fields
                            .iter()
                            .find(|f| name_eq(f.name(), field_name, self.config.case_sensitive))
                            .ok_or_else(|| {
                                PlanError::analysis(format!(
                                    "cannot find struct field: {field_name}"
                                ))
                            })?;
                        (
                            get_field(child.expr, field.name().as_str()),
                            format!("{child_name}.{}", field.name()),
                        )
                    }
                    (
                        DataType::List(_) | DataType::LargeList(_) | DataType::FixedSizeList(_, _),
                        _,
                    ) => (
                        // Spark uses 0-based array indexing for `getItem`.
                        array_element(child.expr, key.expr + lit(1i64)),
                        format!("{child_name}[{key_name}]"),
                    ),
                    _ => (
                        Expr::ScalarFunction(
                            datafusion::logical_expr::expr::ScalarFunction::new_udf(
                                datafusion::functions::core::get_field(),
                                vec![child.expr, key.expr],
                            ),
                        ),
                        format!("{child_name}[{key_name}]"),
                    ),
                };
                Ok(NamedExpr::new(vec![name], expr))
            }
            E::UpdateFields {
                struct_expression,
                field_name,
                value_expression,
            } => {
                let base = self
                    .resolve_named_expression(*struct_expression, schema, state)
                    .await?;
                let value = match value_expression {
                    Some(v) => Some(self.resolve_expression(*v, schema, state).await?),
                    None => None,
                };
                let path: Vec<String> = field_name.into();
                let expr = self.update_struct_fields(base.expr.clone(), &path, value, schema)?;
                Ok(NamedExpr::new(base.name, expr))
            }
            E::UnresolvedNamedLambdaVariable(variable) => {
                self.resolve_attribute(variable.name, None, schema, state)
            }
            E::LambdaFunction {
                function,
                arguments,
            } => {
                let params: Vec<String> = arguments
                    .into_iter()
                    .map(|x| {
                        let parts: Vec<String> = x.name.into();
                        parts.join(".")
                    })
                    .collect();
                state.push_lambda_variables(&params);
                let body = self
                    .resolve_named_expression(*function, schema, state)
                    .await;
                state.pop_lambda_variables(params.len());
                let body = body?;
                let name = format!(
                    "lambdafunction({}, {})",
                    body.single_name()?,
                    params.join(", ")
                );
                Ok(NamedExpr::new(
                    vec![name],
                    Expr::Lambda(datafusion::logical_expr::expr::Lambda::new(
                        params, body.expr,
                    )),
                ))
            }
            E::CommonInlineUserDefinedFunction(udf) => Err(PlanError::unsupported(format!(
                "user-defined function {} (Python/Scala UDFs are not supported)",
                udf.function_name.as_ref()
            ))),
            E::NamedArgument { key, value } => {
                let value = self.resolve_named_expression(*value, schema, state).await?;
                Ok(NamedExpr::new(
                    vec![format!("{key} => {}", value.single_name()?)],
                    value.expr,
                ))
            }
            E::DefaultColumnValue => Err(PlanError::unsupported("DEFAULT column value")),
            E::Placeholder(name) => {
                let value = if let Some(index) = name.strip_prefix('$') {
                    let index: usize = index
                        .parse()
                        .map_err(|_| PlanError::invalid(format!("invalid parameter: {name}")))?;
                    state
                        .get_positional_parameter(index.saturating_sub(1))
                        .cloned()
                } else {
                    let key = name.trim_start_matches(':');
                    state.get_named_parameter(key).cloned()
                };
                let value = value.ok_or_else(|| {
                    PlanError::analysis(format!(
                        "[UNBOUND_SQL_PARAMETER] Found the unbound parameter: {name}."
                    ))
                })?;
                self.resolve_named_expression(value, schema, state).await
            }
            E::Rollup(_) | E::Cube(_) | E::GroupingSets(_) => {
                let (expr, name) = self.resolve_grouping_set(expr, schema, state).await?;
                Ok(NamedExpr::new(vec![name], expr))
            }
            E::InSubquery {
                expr,
                subquery,
                negated,
            } => {
                let value = self.resolve_named_expression(*expr, schema, state).await?;
                let value_name = value.single_name()?;
                let plan = self.resolve_subquery(*subquery, schema, state).await?;
                let expr = if negated {
                    not_in_subquery(value.expr, Arc::new(plan))
                } else {
                    in_subquery(value.expr, Arc::new(plan))
                };
                Ok(NamedExpr::new(
                    vec![format!("({value_name} IN (listquery()))")],
                    expr,
                ))
            }
            E::ScalarSubquery { subquery } => {
                let plan = self.resolve_subquery(*subquery, schema, state).await?;
                Ok(NamedExpr::new(
                    vec!["scalarsubquery()".to_string()],
                    scalar_subquery(Arc::new(plan)),
                ))
            }
            E::Exists { subquery, negated } => {
                let plan = self.resolve_subquery(*subquery, schema, state).await?;
                let expr = if negated {
                    not_exists(Arc::new(plan))
                } else {
                    exists(Arc::new(plan))
                };
                Ok(NamedExpr::new(vec!["exists()".to_string()], expr))
            }
            E::Subquery {
                plan_id,
                subquery_type,
                in_subquery_values,
                negated,
            } => {
                let subquery = state.get_reference(plan_id).cloned().ok_or_else(|| {
                    PlanError::invalid(format!("subquery reference not found: {plan_id}"))
                })?;
                let expr = match subquery_type {
                    spec::SubqueryType::Scalar => spec::Expr::ScalarSubquery {
                        subquery: Box::new(subquery),
                    },
                    spec::SubqueryType::Exists => spec::Expr::Exists {
                        subquery: Box::new(subquery),
                        negated,
                    },
                    spec::SubqueryType::In => {
                        let value = match <[spec::Expr; 1]>::try_from(in_subquery_values) {
                            Ok([v]) => v,
                            Err(values) => {
                                spec::Expr::UnresolvedFunction(spec::UnresolvedFunction {
                                    function_name: spec::ObjectName::bare("struct"),
                                    arguments: values,
                                    named_arguments: vec![],
                                    is_distinct: false,
                                    is_user_defined_function: false,
                                    is_internal: None,
                                    ignore_nulls: None,
                                    filter: None,
                                    order_by: None,
                                })
                            }
                        };
                        spec::Expr::InSubquery {
                            expr: Box::new(value),
                            subquery: Box::new(subquery),
                            negated,
                        }
                    }
                };
                self.resolve_named_expression(expr, schema, state).await
            }
            E::InList {
                expr,
                list,
                negated,
            } => {
                let value = self.resolve_named_expression(*expr, schema, state).await?;
                let list = self.resolve_named_expressions(list, schema, state).await?;
                let name = format!(
                    "({}{} IN ({}))",
                    value.single_name()?,
                    if negated { " NOT" } else { "" },
                    list.iter()
                        .map(|x| x.single_name())
                        .collect::<PlanResult<Vec<_>>>()?
                        .join(", ")
                );
                let expr = Expr::InList(InList::new(
                    Box::new(value.expr),
                    list.into_iter().map(|x| x.expr).collect(),
                    negated,
                ));
                Ok(NamedExpr::new(vec![name], expr))
            }
            E::IsFalse(x) => {
                self.resolve_unary(*x, schema, state, "IS FALSE", |e| e.is_false())
                    .await
            }
            E::IsNotFalse(x) => {
                self.resolve_unary(*x, schema, state, "IS NOT FALSE", |e| e.is_not_false())
                    .await
            }
            E::IsTrue(x) => {
                self.resolve_unary(*x, schema, state, "IS TRUE", |e| e.is_true())
                    .await
            }
            E::IsNotTrue(x) => {
                self.resolve_unary(*x, schema, state, "IS NOT TRUE", |e| e.is_not_true())
                    .await
            }
            E::IsNull(x) => {
                self.resolve_unary(*x, schema, state, "IS NULL", |e| e.is_null())
                    .await
            }
            E::IsNotNull(x) => {
                self.resolve_unary(*x, schema, state, "IS NOT NULL", |e| e.is_not_null())
                    .await
            }
            E::IsUnknown(x) => {
                self.resolve_unary(*x, schema, state, "IS UNKNOWN", |e| e.is_unknown())
                    .await
            }
            E::IsNotUnknown(x) => {
                self.resolve_unary(*x, schema, state, "IS NOT UNKNOWN", |e| e.is_not_unknown())
                    .await
            }
            E::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let value = self.resolve_named_expression(*expr, schema, state).await?;
                let low = self.resolve_named_expression(*low, schema, state).await?;
                let high = self.resolve_named_expression(*high, schema, state).await?;
                let name = format!(
                    "({}{} BETWEEN {} AND {})",
                    value.single_name()?,
                    if negated { " NOT" } else { "" },
                    low.single_name()?,
                    high.single_name()?
                );
                Ok(NamedExpr::new(
                    vec![name],
                    Expr::Between(Between::new(
                        Box::new(value.expr),
                        negated,
                        Box::new(low.expr),
                        Box::new(high.expr),
                    )),
                ))
            }
            E::IsDistinctFrom { left, right } => {
                let left = self.resolve_named_expression(*left, schema, state).await?;
                let right = self.resolve_named_expression(*right, schema, state).await?;
                let name = format!(
                    "(NOT ({} <=> {}))",
                    left.single_name()?,
                    right.single_name()?
                );
                Ok(NamedExpr::new(
                    vec![name],
                    datafusion::logical_expr::binary_expr(
                        left.expr,
                        datafusion::logical_expr::Operator::IsDistinctFrom,
                        right.expr,
                    ),
                ))
            }
            E::IsNotDistinctFrom { left, right } => {
                let left = self.resolve_named_expression(*left, schema, state).await?;
                let right = self.resolve_named_expression(*right, schema, state).await?;
                let name = format!("({} <=> {})", left.single_name()?, right.single_name()?);
                Ok(NamedExpr::new(
                    vec![name],
                    datafusion::logical_expr::binary_expr(
                        left.expr,
                        datafusion::logical_expr::Operator::IsNotDistinctFrom,
                        right.expr,
                    ),
                ))
            }
            E::SimilarTo {
                expr,
                pattern,
                negated,
                escape_char,
                case_insensitive,
            } => {
                let value = self.resolve_named_expression(*expr, schema, state).await?;
                let pattern = self
                    .resolve_named_expression(*pattern, schema, state)
                    .await?;
                let name = format!(
                    "{}{} SIMILAR TO {}",
                    value.single_name()?,
                    if negated { " NOT" } else { "" },
                    pattern.single_name()?
                );
                Ok(NamedExpr::new(
                    vec![name],
                    Expr::SimilarTo(Like::new(
                        negated,
                        Box::new(value.expr),
                        Box::new(pattern.expr),
                        escape_char,
                        case_insensitive,
                    )),
                ))
            }
            E::Table { .. } => Err(PlanError::unsupported("table expression")),
            E::UnresolvedDate { value } => {
                let name = format!("DATE '{value}'");
                Ok(NamedExpr::new(
                    vec![name],
                    Expr::Cast(Cast::new(Box::new(lit(value)), DataType::Date32)),
                ))
            }
            E::UnresolvedTime { value } => {
                let name = format!("TIME '{value}'");
                Ok(NamedExpr::new(
                    vec![name],
                    Expr::Cast(Cast::new(
                        Box::new(lit(value)),
                        DataType::Time64(datafusion::arrow::datatypes::TimeUnit::Microsecond),
                    )),
                ))
            }
            E::UnresolvedTimestamp {
                value,
                timestamp_type,
            } => {
                let timezone = self.resolve_timezone(&timestamp_type)?;
                let name = match timezone {
                    Some(_) => format!("TIMESTAMP '{value}'"),
                    None => format!("TIMESTAMP_NTZ '{value}'"),
                };
                Ok(NamedExpr::new(
                    vec![name],
                    Expr::Cast(Cast::new(
                        Box::new(lit(value)),
                        DataType::Timestamp(
                            datafusion::arrow::datatypes::TimeUnit::Microsecond,
                            timezone,
                        ),
                    )),
                ))
            }
            E::IdentifierClause { .. } => Err(PlanError::unsupported("IDENTIFIER clause")),
        }
    }

    async fn resolve_unary(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
        suffix: &str,
        f: impl FnOnce(Expr) -> Expr + Send,
    ) -> PlanResult<NamedExpr> {
        let inner = self.resolve_named_expression(expr, schema, state).await?;
        let name = format!("({} {suffix})", inner.single_name()?);
        Ok(NamedExpr::new(vec![name], f(inner.expr)))
    }

    pub(crate) fn expand_regex(
        &self,
        pattern: &str,
        plan_id: Option<i64>,
        schema: &DFSchemaRef,
        state: &PlanResolverState,
    ) -> PlanResult<Vec<NamedExpr>> {
        // The pattern is a backquoted regular expression, optionally qualified (e.g. `t.`a.*``).
        let (qualifier, pattern) = match pattern.rsplit_once('.') {
            Some((q, p)) if p.starts_with('`') && !q.ends_with('`') => (Some(q.to_string()), p),
            _ => (None, pattern),
        };
        let pattern = pattern.trim_matches('`');
        let regex = regex::Regex::new(&format!("^(?:{pattern})$"))
            .map_err(|e| PlanError::invalid(format!("invalid column regex: {e}")))?;
        let plan_columns = plan_id.and_then(|id| state.get_plan_id_columns(id));
        let mut out = vec![];
        for (q, field) in schema.iter() {
            let column = Column::new(q.cloned(), field.name());
            if let Some(columns) = plan_columns
                && !columns.contains(&column)
            {
                continue;
            }
            if let Some(qualifier) = &qualifier {
                match q {
                    Some(q)
                        if qualifier_matches(
                            q,
                            std::slice::from_ref(qualifier),
                            self.config.case_sensitive,
                        ) => {}
                    _ => continue,
                }
            }
            if regex.is_match(field.name()) {
                out.push(NamedExpr::new(
                    vec![field.name().clone()],
                    Expr::Column(column),
                ));
            }
        }
        Ok(out)
    }

    fn update_struct_fields(
        &self,
        base: Expr,
        path: &[String],
        value: Option<Expr>,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let data_type = base.get_type(schema)?;
        let DataType::Struct(fields) = data_type else {
            return Err(PlanError::analysis(format!(
                "cannot update fields of non-struct type: {data_type}"
            )));
        };
        let Some((head, rest)) = path.split_first() else {
            return Err(PlanError::invalid("empty field name"));
        };
        let mut args = vec![];
        let mut found = false;
        for field in fields.iter() {
            let current = get_field(base.clone(), field.name().as_str());
            if name_eq(field.name(), head, self.config.case_sensitive) {
                found = true;
                if rest.is_empty() {
                    if let Some(value) = &value {
                        args.push(lit(field.name().as_str()));
                        args.push(value.clone());
                    }
                } else {
                    args.push(lit(field.name().as_str()));
                    args.push(self.update_struct_fields(current, rest, value.clone(), schema)?);
                }
            } else {
                args.push(lit(field.name().as_str()));
                args.push(current);
            }
        }
        if !found {
            match (rest.is_empty(), value) {
                (true, Some(value)) => {
                    args.push(lit(head.as_str()));
                    args.push(value);
                }
                (_, None) => {}
                (false, Some(_)) => {
                    return Err(PlanError::analysis(format!(
                        "cannot find struct field: {head}"
                    )));
                }
            }
        }
        Ok(named_struct(args))
    }

    #[async_recursion]
    pub(crate) async fn resolve_grouping_set(
        &self,
        expr: spec::Expr,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<(Expr, String)> {
        match expr {
            spec::Expr::Rollup(exprs) => {
                let exprs = self.resolve_named_expressions(exprs, schema, state).await?;
                let name = format!("rollup({})", join_names(&exprs)?);
                Ok((
                    Expr::GroupingSet(GroupingSet::Rollup(
                        exprs.into_iter().map(|x| x.expr).collect(),
                    )),
                    name,
                ))
            }
            spec::Expr::Cube(exprs) => {
                let exprs = self.resolve_named_expressions(exprs, schema, state).await?;
                let name = format!("cube({})", join_names(&exprs)?);
                Ok((
                    Expr::GroupingSet(GroupingSet::Cube(
                        exprs.into_iter().map(|x| x.expr).collect(),
                    )),
                    name,
                ))
            }
            spec::Expr::GroupingSets(sets) => {
                let mut out = vec![];
                for set in sets {
                    out.push(self.resolve_expressions(set, schema, state).await?);
                }
                Ok((
                    Expr::GroupingSet(GroupingSet::GroupingSets(out)),
                    "grouping sets".to_string(),
                ))
            }
            _ => Err(PlanError::internal("expected grouping set expression")),
        }
    }

    pub(crate) async fn resolve_subquery(
        &self,
        subquery: spec::QueryPlan,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<datafusion::logical_expr::LogicalPlan> {
        state.push_outer_schema(Arc::clone(schema));
        let result = self.resolve_query_plan(subquery, state).await;
        state.pop_outer_schema();
        result
    }

    async fn resolve_window_expression(
        &self,
        window_function: spec::Expr,
        window: spec::Window,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let window = match window {
            spec::Window::Named(name) => state
                .get_named_window(name.as_ref())
                .cloned()
                .ok_or_else(|| {
                    PlanError::analysis(format!("window not found: {}", name.as_ref()))
                })?,
            w => w,
        };
        let spec::Window::Unnamed {
            cluster_by: _,
            partition_by,
            order_by,
            frame,
        } = window
        else {
            return Err(PlanError::internal("unresolved named window"));
        };
        let function = self
            .resolve_named_expression(window_function, schema, state)
            .await?;
        let partition_by = self
            .resolve_named_expressions(partition_by, schema, state)
            .await?;
        let order_by = self.resolve_sort_orders(order_by, schema, state).await?;
        let has_order = !order_by.is_empty();
        let function_name = function.single_name()?;
        let window_frame = match frame {
            Some(frame) => self.resolve_window_frame(frame, schema, state).await?,
            None => WindowFrame::new(if has_order { Some(false) } else { None }),
        };
        let (fun, args, distinct, null_treatment) = match function.expr {
            Expr::AggregateFunction(AggregateFunction {
                func,
                params:
                    AggregateFunctionParams {
                        args,
                        distinct,
                        null_treatment,
                        ..
                    },
            }) => (
                WindowFunctionDefinition::AggregateUDF(func),
                args,
                distinct,
                null_treatment,
            ),
            Expr::WindowFunction(w) => {
                let WindowFunction {
                    fun,
                    params:
                        WindowFunctionParams {
                            args,
                            distinct,
                            null_treatment,
                            ..
                        },
                } = *w;
                (fun, args, distinct, null_treatment)
            }
            other => {
                return Err(PlanError::analysis(format!(
                    "expression is not a window function: {other}"
                )));
            }
        };
        let mut builder = Expr::from(WindowFunction::new(fun, args))
            .partition_by(partition_by.iter().map(|x| x.expr.clone()).collect())
            .order_by(order_by)
            .window_frame(window_frame);
        if let Some(null_treatment) = null_treatment {
            builder = builder.null_treatment(null_treatment);
        }
        if distinct {
            builder = builder.distinct();
        }
        let expr = builder.build()?;
        let name = format!(
            "{} OVER ({})",
            function_name,
            if partition_by.is_empty() {
                String::new()
            } else {
                format!("PARTITION BY {}", join_names(&partition_by)?)
            }
        );
        Ok(NamedExpr::new(vec![name], expr))
    }

    async fn resolve_window_frame(
        &self,
        frame: spec::WindowFrame,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrame> {
        let spec::WindowFrame {
            frame_type,
            lower,
            upper,
        } = frame;
        let units = match frame_type {
            spec::WindowFrameType::Row => WindowFrameUnits::Rows,
            spec::WindowFrameType::Range => WindowFrameUnits::Range,
        };
        let lower = self
            .resolve_window_frame_bound(lower, &units, true, schema, state)
            .await?;
        let upper = self
            .resolve_window_frame_bound(upper, &units, false, schema, state)
            .await?;
        Ok(WindowFrame::new_bounds(units, lower, upper))
    }

    async fn resolve_window_frame_bound(
        &self,
        bound: spec::WindowFrameBoundary,
        units: &WindowFrameUnits,
        is_lower: bool,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<WindowFrameBound> {
        let null = match units {
            WindowFrameUnits::Rows => ScalarValue::UInt64(None),
            _ => ScalarValue::Null,
        };
        let value_of = |expr: Expr| -> PlanResult<ScalarValue> {
            match expr {
                Expr::Literal(v, _) => Ok(v),
                Expr::Negative(e) => match *e {
                    Expr::Literal(v, _) => Ok(v.arithmetic_negate()?),
                    other => Err(PlanError::invalid(format!(
                        "window frame boundary must be a literal: {other}"
                    ))),
                },
                other => Err(PlanError::invalid(format!(
                    "window frame boundary must be a literal: {other}"
                ))),
            }
        };
        let to_rows = |v: ScalarValue| -> PlanResult<ScalarValue> {
            match units {
                WindowFrameUnits::Rows => {
                    let v = v.cast_to(&DataType::Int64)?;
                    match v {
                        ScalarValue::Int64(Some(x)) => {
                            Ok(ScalarValue::UInt64(Some(x.unsigned_abs())))
                        }
                        _ => Err(PlanError::invalid("invalid window frame boundary")),
                    }
                }
                _ => Ok(v),
            }
        };
        let is_negative = |v: &ScalarValue| -> bool {
            v.cast_to(&DataType::Float64)
                .ok()
                .and_then(|x| match x {
                    ScalarValue::Float64(Some(f)) => Some(f < 0.0),
                    _ => None,
                })
                .unwrap_or(false)
        };
        Ok(match bound {
            spec::WindowFrameBoundary::CurrentRow => WindowFrameBound::CurrentRow,
            spec::WindowFrameBoundary::UnboundedPreceding => WindowFrameBound::Preceding(null),
            spec::WindowFrameBoundary::UnboundedFollowing => WindowFrameBound::Following(null),
            spec::WindowFrameBoundary::Preceding(e) => {
                let v = value_of(self.resolve_expression(*e, schema, state).await?)?;
                WindowFrameBound::Preceding(to_rows(v)?)
            }
            spec::WindowFrameBoundary::Following(e) => {
                let v = value_of(self.resolve_expression(*e, schema, state).await?)?;
                WindowFrameBound::Following(to_rows(v)?)
            }
            spec::WindowFrameBoundary::Value(e) => {
                let v = value_of(self.resolve_expression(*e, schema, state).await?)?;
                // Spark uses Long.MinValue/MaxValue for unbounded boundaries.
                let unbounded = matches!(
                    v.cast_to(&DataType::Int64),
                    Ok(ScalarValue::Int64(Some(i64::MIN | i64::MAX)))
                );
                if unbounded {
                    if is_lower {
                        WindowFrameBound::Preceding(null)
                    } else {
                        WindowFrameBound::Following(null)
                    }
                } else if is_negative(&v) {
                    WindowFrameBound::Preceding(to_rows(v.arithmetic_negate()?)?)
                } else if matches!(v.cast_to(&DataType::Float64), Ok(ScalarValue::Float64(Some(f))) if f == 0.0)
                {
                    WindowFrameBound::CurrentRow
                } else {
                    WindowFrameBound::Following(to_rows(v)?)
                }
            }
        })
    }
}

pub(crate) fn join_names(exprs: &[NamedExpr]) -> PlanResult<String> {
    Ok(exprs
        .iter()
        .map(|x| x.single_name())
        .collect::<PlanResult<Vec<_>>>()?
        .join(", "))
}
