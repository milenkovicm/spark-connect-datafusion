//! Resolves Spark function calls into DataFusion expressions.
//!
//! Lookup order:
//! 1. Spark operators and special forms handled here (e.g. `+`, `==`, `when`, `struct`,
//!    `count(*)`, `collect_list`), following Spark semantics.
//! 2. Aliases from Spark names to DataFusion names.
//! 3. Any scalar, aggregate, window, or higher-order function registered in the
//!    session (DataFusion built-ins overridden by `datafusion-spark`).
use std::sync::Arc;

use datafusion::arrow::datatypes::DataType;
use datafusion::common::{DFSchemaRef, ScalarValue};
use datafusion::functions::core::expr_fn::named_struct;
use datafusion::logical_expr::expr::{
    AggregateFunction, HigherOrderFunction, Like, NullTreatment, ScalarFunction, WindowFunction,
};
use datafusion::logical_expr::{
    Case, Cast, Expr, ExprSchemable, Operator, SortExpr, WindowFunctionDefinition, binary_expr, lit,
};

use crate::resolver::PlanResolver;
use crate::resolver::error::{PlanError, PlanResult};
use crate::resolver::expression::NamedExpr;
use crate::resolver::formatter::PlanFormatter;
use crate::resolver::state::PlanResolverState;
use crate::spec;

/// Spark function names that map to a differently named DataFusion function.
fn function_alias(name: &str) -> &str {
    match name {
        "mean" => "avg",
        "std" | "stddev_samp" => "stddev",
        "variance" => "var_samp",
        "ifnull" | "nvl" => "coalesce",
        "array_agg" => "array_agg",
        "every" => "bool_and",
        "some" | "any" => "bool_or",
        "approx_percentile" => "approx_percentile_cont",
        "percentile_approx" => "approx_percentile_cont",
        "char_length" | "character_length" | "len" => "length",
        "lcase" => "lower",
        "ucase" => "upper",
        "power" => "pow",
        "ln" => "ln",
        "ceiling" => "ceil",
        "dayofmonth" | "day" => "dayofmonth",
        "random" => "rand",
        "first_value" => "first_value",
        "last_value" => "last_value",
        "position" | "locate" => "strpos",
        "sign" | "signum" => "signum",
        "array_size" => "array_length",
        "cardinality" => "size",
        "create_map" => "map",
        // `EXTRACT(field FROM source)` is parsed into `extract(field, source)`; datafusion-spark
        // implements it as Spark's `date_part` (registered by `with_spark_features`).
        "extract" => "date_part",
        x => x,
    }
}

impl PlanResolver<'_> {
    pub(crate) async fn resolve_unresolved_function(
        &self,
        function: spec::UnresolvedFunction,
        schema: &DFSchemaRef,
        state: &mut PlanResolverState,
    ) -> PlanResult<NamedExpr> {
        let spec::UnresolvedFunction {
            function_name,
            arguments,
            named_arguments,
            is_distinct,
            is_user_defined_function: _,
            is_internal: _,
            ignore_nulls,
            filter,
            order_by,
        } = function;
        let parts: Vec<String> = function_name.into();
        let name = parts
            .last()
            .cloned()
            .ok_or_else(|| PlanError::invalid("empty function name"))?
            .to_lowercase();

        // `count(*)` and other star arguments
        let mut args: Vec<NamedExpr> = vec![];
        for argument in arguments {
            match argument {
                spec::Expr::UnresolvedStar {
                    target,
                    plan_id,
                    wildcard_options,
                } => {
                    if name == "count" {
                        args.push(NamedExpr::new(vec!["1".to_string()], lit(1i64)));
                    } else if target.is_none() && plan_id.is_none() && name != "struct" {
                        args.push(NamedExpr::new(vec!["*".to_string()], lit(1i64)));
                    } else {
                        args.extend(self.expand_star(
                            target,
                            plan_id,
                            &wildcard_options,
                            schema,
                            state,
                        )?);
                    }
                }
                other => args.push(self.resolve_named_expression(other, schema, state).await?),
            }
        }
        for (key, value) in named_arguments {
            let value = self.resolve_named_expression(value, schema, state).await?;
            args.push(NamedExpr::new(
                vec![format!("{} => {}", key.as_ref(), value.single_name()?)],
                value.expr,
            ));
        }
        let filter = match filter {
            Some(f) => Some(Box::new(self.resolve_expression(*f, schema, state).await?)),
            None => None,
        };
        let order_by = match order_by {
            Some(o) => self.resolve_sort_orders(o, schema, state).await?,
            None => vec![],
        };
        let names = args
            .iter()
            .map(|x| x.single_name())
            .collect::<PlanResult<Vec<_>>>()?;
        let display = self
            .formatter()
            .function_to_string(
                &name,
                names.iter().map(|x| x.as_str()).collect(),
                is_distinct,
            )
            .unwrap_or_else(|_| format!("{name}({})", names.join(", ")));
        let input = FunctionInput {
            args: args.into_iter().map(|x| x.expr).collect(),
            names,
            distinct: is_distinct,
            ignore_nulls,
            filter,
            order_by,
        };
        let expr = self.resolve_function_call(&name, input, schema)?;
        let display = match name.as_str() {
            "count" if display == "count(*)" => "count(1)".to_string(),
            _ => display,
        };
        Ok(NamedExpr::new(vec![display], expr))
    }

    fn resolve_function_call(
        &self,
        name: &str,
        input: FunctionInput,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        if let Some(expr) = self.resolve_special_function(name, &input, schema)? {
            return Ok(expr);
        }
        let name = function_alias(name);
        if let Some(expr) = self.resolve_special_function(name, &input, schema)? {
            return Ok(expr);
        }
        self.resolve_registered_function(name, input, schema)
    }

    fn resolve_registered_function(
        &self,
        name: &str,
        input: FunctionInput,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        let state = self.ctx.state();
        let FunctionInput {
            args,
            names: _,
            distinct,
            ignore_nulls,
            filter,
            order_by,
        } = input;
        let null_treatment = ignore_nulls.map(|x| {
            if x {
                NullTreatment::IgnoreNulls
            } else {
                NullTreatment::RespectNulls
            }
        });
        if let Some(udf) = state.scalar_functions().get(name) {
            return Ok(Expr::ScalarFunction(ScalarFunction::new_udf(
                Arc::clone(udf),
                args,
            )));
        }
        if let Some(udaf) = state.aggregate_functions().get(name) {
            return Ok(Expr::AggregateFunction(AggregateFunction::new_udf(
                Arc::clone(udaf),
                args,
                distinct,
                filter,
                order_by,
                null_treatment,
            )));
        }
        if let Some(udwf) = state.window_functions().get(name) {
            return Ok(Expr::from(WindowFunction::new(
                WindowFunctionDefinition::WindowUDF(Arc::clone(udwf)),
                args,
            )));
        }
        if let Some(hof) = state.higher_order_functions().get(name) {
            let expr = Expr::HigherOrderFunction(HigherOrderFunction::new(Arc::clone(hof), args));
            return Ok(expr.resolve_lambda_variables(schema)?.data);
        }
        Err(PlanError::analysis(format!(
            "[UNRESOLVED_ROUTINE] Cannot resolve routine `{name}` on search path [`system`.`builtin`, `system`.`session`]."
        )))
    }

    fn call(&self, name: &str, args: Vec<Expr>, schema: &DFSchemaRef) -> PlanResult<Expr> {
        self.resolve_registered_function(
            name,
            FunctionInput {
                args,
                names: vec![],
                distinct: false,
                ignore_nulls: None,
                filter: None,
                order_by: vec![],
            },
            schema,
        )
    }

    fn aggregate(
        &self,
        name: &str,
        args: Vec<Expr>,
        input: &FunctionInput,
        distinct: bool,
        filter: Option<Box<Expr>>,
        schema: &DFSchemaRef,
    ) -> PlanResult<Expr> {
        self.resolve_registered_function(
            name,
            FunctionInput {
                args,
                names: vec![],
                distinct,
                ignore_nulls: input.ignore_nulls,
                filter,
                order_by: input.order_by.clone(),
            },
            schema,
        )
    }

    /// Spark operators and functions whose semantics differ from (or do not exist in)
    /// the DataFusion function registry.
    fn resolve_special_function(
        &self,
        name: &str,
        input: &FunctionInput,
        schema: &DFSchemaRef,
    ) -> PlanResult<Option<Expr>> {
        let args = input.args.clone();
        let binary = |op: Operator| -> PlanResult<Option<Expr>> {
            let (l, r) = two(args.clone())?;
            Ok(Some(binary_expr(l, op, r)))
        };
        let expr = match name {
            "+" => match args.len() {
                1 => one(args)?,
                _ => return binary(Operator::Plus),
            },
            "-" => match args.len() {
                1 => Expr::Negative(Box::new(one(args)?)),
                _ => return binary(Operator::Minus),
            },
            "negative" => Expr::Negative(Box::new(one(args)?)),
            "positive" => one(args)?,
            "*" => return binary(Operator::Multiply),
            "/" => {
                // Spark's `/` always performs fractional division.
                let (l, r) = two(args)?;
                let (l, r) = (
                    self.to_fractional(l, schema)?,
                    self.to_fractional(r, schema)?,
                );
                binary_expr(l, Operator::Divide, r)
            }
            "div" => {
                let (l, r) = two(args)?;
                Expr::Cast(Cast::new(
                    Box::new(binary_expr(
                        cast(l, DataType::Int64),
                        Operator::Divide,
                        cast(r, DataType::Int64),
                    )),
                    DataType::Int64,
                ))
            }
            "%" | "mod" => return binary(Operator::Modulo),
            "==" | "=" => return binary(Operator::Eq),
            "!=" | "<>" => return binary(Operator::NotEq),
            "<" => return binary(Operator::Lt),
            "<=" => return binary(Operator::LtEq),
            ">" => return binary(Operator::Gt),
            ">=" => return binary(Operator::GtEq),
            "<=>" | "equal_null" => return binary(Operator::IsNotDistinctFrom),
            "and" | "&&" => return binary(Operator::And),
            "or" => return binary(Operator::Or),
            "not" | "!" => Expr::Not(Box::new(one(args)?)),
            "&" => return binary(Operator::BitwiseAnd),
            "|" => return binary(Operator::BitwiseOr),
            "^" => return binary(Operator::BitwiseXor),
            "<<" | "shiftleft" => return binary(Operator::BitwiseShiftLeft),
            ">>" | "shiftright" => return binary(Operator::BitwiseShiftRight),
            "||" => self.call("concat", args, schema)?,
            "isnull" => one(args)?.is_null(),
            "isnotnull" => one(args)?.is_not_null(),
            "in" => {
                let (value, list) = args
                    .split_first()
                    .ok_or_else(|| PlanError::invalid("in requires arguments"))?;
                value.clone().in_list(list.to_vec(), false)
            }
            "like" | "ilike" => {
                let case_insensitive = name == "ilike";
                let (value, pattern, escape) = match args.len() {
                    2 => {
                        let (v, p) = two(args)?;
                        (v, p, None)
                    }
                    3 => {
                        let (v, p, e) = three(args)?;
                        let escape = match e {
                            Expr::Literal(ScalarValue::Utf8(Some(s)), _) => s.chars().next(),
                            _ => None,
                        };
                        (v, p, escape)
                    }
                    _ => {
                        return Err(PlanError::invalid(format!(
                            "{name} requires 2 or 3 arguments"
                        )));
                    }
                };
                Expr::Like(Like::new(
                    false,
                    Box::new(value),
                    Box::new(pattern),
                    escape,
                    case_insensitive,
                ))
            }
            "rlike" | "regexp" | "regexp_like" => return binary(Operator::RegexMatch),
            "when" | "case" => {
                let mut args = args;
                let else_expr = if args.len() % 2 == 1 {
                    args.pop().map(Box::new)
                } else {
                    None
                };
                let mut when_then = vec![];
                let mut iter = args.into_iter();
                while let (Some(w), Some(t)) = (iter.next(), iter.next()) {
                    when_then.push((Box::new(w), Box::new(t)));
                }
                Expr::Case(Case::new(None, when_then, else_expr))
            }
            "if" | "iff" => {
                let (c, t, e) = three(args)?;
                Expr::Case(Case::new(
                    None,
                    vec![(Box::new(c), Box::new(t))],
                    Some(Box::new(e)),
                ))
            }
            "nvl2" => {
                let (a, b, c) = three(args)?;
                Expr::Case(Case::new(
                    None,
                    vec![(Box::new(a.is_not_null()), Box::new(b))],
                    Some(Box::new(c)),
                ))
            }
            "struct" => {
                let fields = args
                    .into_iter()
                    .zip(input.names.iter())
                    .enumerate()
                    .flat_map(|(i, (expr, name))| {
                        let field_name = match &expr {
                            Expr::Column(c) => c.name.clone(),
                            Expr::ScalarFunction(_) if !name.contains('(') => {
                                name.rsplit('.').next().unwrap_or(name).to_string()
                            }
                            _ => format!("col{}", i + 1),
                        };
                        [lit(field_name), expr]
                    })
                    .collect();
                named_struct(fields)
            }
            "array" => {
                if args.is_empty() {
                    // `array()` produces an empty array of strings in Spark.
                    Expr::Literal(
                        ScalarValue::List(ScalarValue::new_list_nullable(&[], &DataType::Null)),
                        None,
                    )
                } else {
                    self.call("make_array", args, schema)?
                }
            }
            "map" => {
                if !args.len().is_multiple_of(2) {
                    return Err(PlanError::invalid(
                        "map requires an even number of arguments",
                    ));
                }
                let (keys, values): (Vec<_>, Vec<_>) = args
                    .chunks(2)
                    .map(|kv| (kv[0].clone(), kv[1].clone()))
                    .unzip();
                let keys = self.call("make_array", keys, schema)?;
                let values = self.call("make_array", values, schema)?;
                self.call("map", vec![keys, values], schema)?
            }
            "count" => {
                let args = if args.is_empty() {
                    vec![lit(1i64)]
                } else {
                    args
                };
                if args.len() > 1 {
                    // count(a, b) counts rows where all arguments are non-null
                    let condition = args
                        .iter()
                        .map(|x| x.clone().is_not_null())
                        .reduce(|a, b| a.and(b))
                        .unwrap_or(lit(true));
                    let filter = match &input.filter {
                        Some(f) => Some(Box::new((**f).clone().and(condition))),
                        None => Some(Box::new(condition)),
                    };
                    if input.distinct {
                        let s = named_struct(
                            args.iter()
                                .enumerate()
                                .flat_map(|(i, x)| [lit(format!("c{i}")), x.clone()])
                                .collect(),
                        );
                        self.aggregate("count", vec![s], input, true, filter, schema)?
                    } else {
                        self.aggregate("count", vec![lit(1i64)], input, false, filter, schema)?
                    }
                } else {
                    self.aggregate(
                        "count",
                        args,
                        input,
                        input.distinct,
                        input.filter.clone(),
                        schema,
                    )?
                }
            }
            "count_if" => {
                let condition = one(args)?;
                let filter = match &input.filter {
                    Some(f) => Some(Box::new((**f).clone().and(condition))),
                    None => Some(Box::new(condition)),
                };
                self.aggregate("count", vec![lit(1i64)], input, false, filter, schema)?
            }
            "collect_list" | "collect_set" => {
                // Spark ignores nulls when collecting values.
                let value = one(args)?;
                let not_null = value.clone().is_not_null();
                let filter = match &input.filter {
                    Some(f) => Some(Box::new((**f).clone().and(not_null))),
                    None => Some(Box::new(not_null)),
                };
                let distinct = name == "collect_set" || input.distinct;
                let agg =
                    self.aggregate("array_agg", vec![value], input, distinct, filter, schema)?;
                // `array_agg` returns NULL for no input rows while Spark returns an empty array.
                self.call(
                    "coalesce",
                    vec![
                        agg.clone(),
                        Expr::Cast(Cast::new(
                            Box::new(self.call("make_array", vec![], schema)?),
                            agg.get_type(schema).unwrap_or(DataType::Null),
                        )),
                    ],
                    schema,
                )
                .unwrap_or(agg)
            }
            "first" | "last" => {
                let mut args = args;
                let ignore_nulls = match args.len() {
                    2 => match args.pop() {
                        Some(Expr::Literal(ScalarValue::Boolean(Some(b)), _)) => Some(b),
                        _ => {
                            return Err(PlanError::invalid(format!(
                                "{name}: ignoreNulls must be a boolean literal"
                            )));
                        }
                    },
                    _ => input.ignore_nulls,
                };
                let input = FunctionInput {
                    args,
                    names: vec![],
                    distinct: false,
                    ignore_nulls,
                    filter: input.filter.clone(),
                    order_by: input.order_by.clone(),
                };
                let function = if name == "first" {
                    "first_value"
                } else {
                    "last_value"
                };
                self.resolve_registered_function(function, input, schema)?
            }
            "approx_count_distinct" => {
                let value = args.into_iter().next().ok_or_else(|| {
                    PlanError::invalid("approx_count_distinct requires an argument")
                })?;
                self.aggregate(
                    "approx_distinct",
                    vec![value],
                    input,
                    false,
                    input.filter.clone(),
                    schema,
                )?
            }
            "approx_percentile_cont" => {
                // Spark: percentile_approx(col, percentage [, accuracy])
                let mut args = args;
                if args.len() == 3 {
                    args.pop();
                }
                self.aggregate(
                    "approx_percentile_cont",
                    args,
                    input,
                    false,
                    input.filter.clone(),
                    schema,
                )?
            }
            "nanvl" => {
                let (a, b) = two(args)?;
                let is_nan = self.call("isnan", vec![a.clone()], schema)?;
                Expr::Case(Case::new(
                    None,
                    vec![(Box::new(is_nan), Box::new(b))],
                    Some(Box::new(a)),
                ))
            }
            "monotonically_increasing_id" => {
                return Err(PlanError::unsupported("monotonically_increasing_id"));
            }
            "spark_partition_id" => lit(0i32),
            "input_file_name" => lit(""),
            "current_database" | "current_schema" => lit(self
                .ctx
                .state()
                .config()
                .options()
                .catalog
                .default_schema
                .clone()),
            "current_catalog" => lit(self
                .ctx
                .state()
                .config()
                .options()
                .catalog
                .default_catalog
                .clone()),
            "current_user" | "user" | "session_user" => lit("spark"),
            "version" => lit(format!("{} standalone", crate::config::spark_version())),
            "typeof" => {
                let data_type = one(args)?.get_type(schema)?;
                lit(self.formatter().data_type_to_simple_string(&data_type)?)
            }
            _ => return Ok(None),
        };
        Ok(Some(expr))
    }

    fn to_fractional(&self, expr: Expr, schema: &DFSchemaRef) -> PlanResult<Expr> {
        let data_type = expr.get_type(schema)?;
        Ok(match data_type {
            DataType::Decimal128(_, _)
            | DataType::Decimal256(_, _)
            | DataType::Float16
            | DataType::Float32
            | DataType::Float64 => expr,
            DataType::Duration(_) | DataType::Interval(_) => expr,
            _ => cast(expr, DataType::Float64),
        })
    }
}

pub(crate) struct FunctionInput {
    pub args: Vec<Expr>,
    pub names: Vec<String>,
    pub distinct: bool,
    pub ignore_nulls: Option<bool>,
    pub filter: Option<Box<Expr>>,
    pub order_by: Vec<SortExpr>,
}

fn cast(expr: Expr, data_type: DataType) -> Expr {
    Expr::Cast(Cast::new(Box::new(expr), data_type))
}

fn one(args: Vec<Expr>) -> PlanResult<Expr> {
    match <[Expr; 1]>::try_from(args) {
        Ok([a]) => Ok(a),
        Err(args) => Err(PlanError::invalid(format!(
            "expected 1 argument, got {}",
            args.len()
        ))),
    }
}

fn two(args: Vec<Expr>) -> PlanResult<(Expr, Expr)> {
    match <[Expr; 2]>::try_from(args) {
        Ok([a, b]) => Ok((a, b)),
        Err(args) => Err(PlanError::invalid(format!(
            "expected 2 arguments, got {}",
            args.len()
        ))),
    }
}

fn three(args: Vec<Expr>) -> PlanResult<(Expr, Expr, Expr)> {
    match <[Expr; 3]>::try_from(args) {
        Ok([a, b, c]) => Ok((a, b, c)),
        Err(args) => Err(PlanError::invalid(format!(
            "expected 3 arguments, got {}",
            args.len()
        ))),
    }
}
