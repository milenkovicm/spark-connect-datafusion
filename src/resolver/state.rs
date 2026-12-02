//! Mutable state carried through plan resolution.
//!
//! Instead of renaming every column to an opaque field ID, this resolver keeps
//! the user-visible column names and relies on DataFusion qualifiers to disambiguate
//! columns. The state therefore tracks which (qualified) columns each Spark plan ID
//! produced, so that `df["col"]` references can be resolved after joins.
use std::collections::HashMap;

use datafusion::common::{Column, DFSchemaRef};
use datafusion::logical_expr::LogicalPlan;

use crate::spec;

#[derive(Debug, Default)]
pub struct PlanResolverState {
    /// The output columns of each plan with a Spark plan ID.
    plan_ids: HashMap<i64, Vec<Column>>,
    /// Common table expressions visible in the current scope (lowercase name -> plan).
    ctes: HashMap<String, LogicalPlan>,
    /// Schemas of enclosing queries, innermost last, used for correlated subqueries.
    outer_schemas: Vec<DFSchemaRef>,
    /// Plans referenced by `WithRelations` (plan ID -> plan).
    references: HashMap<i64, spec::QueryPlan>,
    /// Named windows from the `WINDOW` clause (lowercase name -> window).
    named_windows: HashMap<String, spec::Window>,
    /// Positional SQL parameters.
    positional_parameters: Vec<spec::Expr>,
    /// Named SQL parameters.
    named_parameters: HashMap<String, spec::Expr>,
    /// Lambda variables in scope (innermost last).
    lambda_variables: Vec<String>,
    /// A counter used to generate unique aliases.
    next_id: usize,
}

impl PlanResolverState {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn next_alias(&mut self, prefix: &str) -> String {
        self.next_id += 1;
        format!("__{prefix}_{}", self.next_id)
    }

    pub fn register_plan_id(&mut self, plan_id: i64, schema: &DFSchemaRef) {
        self.plan_ids.insert(plan_id, schema.columns());
    }

    pub fn get_plan_id_columns(&self, plan_id: i64) -> Option<&Vec<Column>> {
        self.plan_ids.get(&plan_id)
    }

    /// Updates all plan ID mappings after the columns of a plan have been re-qualified.
    pub fn remap_columns(&mut self, mapping: &HashMap<Column, Column>) {
        for columns in self.plan_ids.values_mut() {
            for column in columns.iter_mut() {
                if let Some(new) = mapping.get(column) {
                    *column = new.clone();
                }
            }
        }
    }

    pub fn get_cte(&self, name: &str) -> Option<&LogicalPlan> {
        self.ctes.get(&name.to_lowercase())
    }

    pub fn insert_cte(&mut self, name: &str, plan: LogicalPlan) -> Option<LogicalPlan> {
        self.ctes.insert(name.to_lowercase(), plan)
    }

    pub fn ctes(&self) -> HashMap<String, LogicalPlan> {
        self.ctes.clone()
    }

    pub fn restore_ctes(&mut self, ctes: HashMap<String, LogicalPlan>) {
        self.ctes = ctes;
    }

    pub fn push_outer_schema(&mut self, schema: DFSchemaRef) {
        self.outer_schemas.push(schema);
    }

    pub fn pop_outer_schema(&mut self) {
        self.outer_schemas.pop();
    }

    pub fn outer_schemas(&self) -> &[DFSchemaRef] {
        &self.outer_schemas
    }

    pub fn insert_reference(&mut self, plan_id: i64, plan: spec::QueryPlan) {
        self.references.insert(plan_id, plan);
    }

    pub fn get_reference(&self, plan_id: i64) -> Option<&spec::QueryPlan> {
        self.references.get(&plan_id)
    }

    pub fn insert_named_window(&mut self, name: &str, window: spec::Window) {
        self.named_windows.insert(name.to_lowercase(), window);
    }

    pub fn get_named_window(&self, name: &str) -> Option<&spec::Window> {
        self.named_windows.get(&name.to_lowercase())
    }

    pub fn set_parameters(
        &mut self,
        positional: Vec<spec::Expr>,
        named: Vec<(String, spec::Expr)>,
    ) -> (Vec<spec::Expr>, HashMap<String, spec::Expr>) {
        let old_positional = std::mem::replace(&mut self.positional_parameters, positional);
        let old_named = std::mem::replace(&mut self.named_parameters, named.into_iter().collect());
        (old_positional, old_named)
    }

    pub fn restore_parameters(
        &mut self,
        (positional, named): (Vec<spec::Expr>, HashMap<String, spec::Expr>),
    ) {
        self.positional_parameters = positional;
        self.named_parameters = named;
    }

    pub fn get_positional_parameter(&self, index: usize) -> Option<&spec::Expr> {
        self.positional_parameters.get(index)
    }

    pub fn get_named_parameter(&self, name: &str) -> Option<&spec::Expr> {
        self.named_parameters.get(name)
    }

    pub fn push_lambda_variables(&mut self, names: &[String]) {
        self.lambda_variables.extend(names.iter().cloned());
    }

    pub fn pop_lambda_variables(&mut self, count: usize) {
        let n = self.lambda_variables.len().saturating_sub(count);
        self.lambda_variables.truncate(n);
    }

    pub fn find_lambda_variable(&self, name: &str) -> Option<&String> {
        self.lambda_variables
            .iter()
            .rev()
            .find(|x| x.eq_ignore_ascii_case(name))
    }
}
