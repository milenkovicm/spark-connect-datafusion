//! Resolves Spark commands ([`spec::CommandNode`]).
//!
//! Commands with side effects are executed eagerly during resolution and return a plan
//! that produces the command output (possibly empty). Catalog operations use the
//! DataFusion catalog of the session (temporary views and tables are session-local).
use std::collections::HashMap;
use std::sync::Arc;

use async_recursion::async_recursion;
use datafusion::arrow::array::{
    ArrayRef, BooleanArray, ListBuilder, RecordBatch, StringArray, StringBuilder,
};
use datafusion::arrow::datatypes::{Field, Schema, SchemaRef};
use datafusion::catalog::{MemorySchemaProvider, SchemaProvider};
use datafusion::common::{DFSchema, TableReference};
use datafusion::dataframe::DataFrameWriteOptions;
use datafusion::datasource::{MemTable, ViewTable};
use datafusion::logical_expr::dml::InsertOp;
use datafusion::logical_expr::{EmptyRelation, ExprSchemable, LogicalPlan};

use crate::resolver::PlanResolver;
use crate::resolver::error::{PlanError, PlanResult};
use crate::resolver::formatter::PlanFormatter;
use crate::resolver::show::{
    ShowStringFormat, ShowStringStyle, batches_plan, show_plan, string_plan,
};
use crate::resolver::state::PlanResolverState;
use crate::spec;

const GLOBAL_TEMP_DATABASE: &str = "global_temp";

impl PlanResolver<'_> {
    #[async_recursion]
    pub(crate) async fn resolve_command_plan(
        &self,
        plan: spec::CommandPlan,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::CommandPlan { node, plan_id: _ } = plan;
        use spec::CommandNode as C;
        match node {
            C::ShowString(show) => {
                let spec::ShowString {
                    input,
                    num_rows,
                    truncate,
                    vertical,
                } = show;
                let input = self.resolve_query_plan(*input, state).await?;
                let style = if vertical {
                    ShowStringStyle::Vertical
                } else {
                    ShowStringStyle::Default
                };
                let format = ShowStringFormat::new(style, truncate)
                    .with_timezone(Some(Arc::clone(&self.config.session_timezone)));
                show_plan(self.ctx, input, num_rows, format, "show_string").await
            }
            C::HtmlString(html) => {
                let spec::HtmlString {
                    input,
                    num_rows,
                    truncate,
                } = html;
                let input = self.resolve_query_plan(*input, state).await?;
                let format = ShowStringFormat::new(ShowStringStyle::Html, truncate)
                    .with_timezone(Some(Arc::clone(&self.config.session_timezone)));
                show_plan(self.ctx, input, num_rows, format, "html_string").await
            }
            C::WithRelations { root, references } => {
                for reference in references {
                    if let Some(plan_id) = reference.plan_id {
                        state.insert_reference(plan_id, reference);
                    }
                }
                self.resolve_command_plan(*root, state).await
            }
            C::Explain { mode, input } => {
                let plan = match *input {
                    spec::Plan::Query(q) => self.resolve_query_plan(q, state).await?,
                    spec::Plan::Command(c) => self.resolve_command_plan(c, state).await?,
                };
                let output = crate::resolver::show::explain_plan(self.ctx, plan, mode).await?;
                string_plan("plan", vec![output])
            }
            C::CreateTemporaryView {
                view,
                is_global,
                definition,
            } => {
                let spec::TemporaryViewDefinition {
                    input,
                    columns,
                    if_not_exists,
                    replace,
                    comment: _,
                    properties: _,
                } = definition;
                let mut plan = self.resolve_query_plan(*input, state).await?;
                if let Some(columns) = columns {
                    plan = self.rename_view_columns(plan, columns, state)?;
                }
                let name: String = view.into();
                let reference = if is_global {
                    self.ensure_global_temp_database()?;
                    TableReference::partial(GLOBAL_TEMP_DATABASE, self.normalize(&name))
                } else {
                    TableReference::bare(self.normalize(&name))
                };
                self.register_view(reference, plan, replace, if_not_exists)?;
                empty_plan()
            }
            C::CreateView { view, definition } => {
                let spec::ViewDefinition {
                    definition: _,
                    input,
                    columns,
                    if_not_exists,
                    replace,
                    comment: _,
                    properties: _,
                } = definition;
                let mut plan = self.resolve_query_plan(*input, state).await?;
                if let Some(columns) = columns {
                    plan = self.rename_view_columns(plan, columns, state)?;
                }
                let parts: Vec<String> = view.into();
                let reference = self.table_reference(&parts)?;
                self.register_view(reference, plan, replace, if_not_exists)?;
                empty_plan()
            }
            C::DropTemporaryView {
                view,
                is_global,
                if_exists,
            } => {
                let name: String = view.into();
                let reference = if is_global {
                    TableReference::partial(GLOBAL_TEMP_DATABASE, self.normalize(&name))
                } else {
                    TableReference::bare(self.normalize(&name))
                };
                let dropped = self.ctx.deregister_table(reference)?.is_some();
                if !dropped && !if_exists {
                    return Err(PlanError::analysis(format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The view `{name}` cannot be found."
                    )));
                }
                bool_plan("result", dropped)
            }
            C::DropView { view, if_exists }
            | C::DropTable {
                table: view,
                if_exists,
                ..
            } => {
                let parts: Vec<String> = view.into();
                let reference = self.table_reference(&parts)?;
                let dropped = self.ctx.deregister_table(reference)?.is_some();
                if !dropped && !if_exists {
                    return Err(PlanError::analysis(format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The table or view `{}` cannot be found.",
                        parts.join(".")
                    )));
                }
                empty_plan()
            }
            C::CurrentDatabase => string_plan("current_database()", vec![self.current_database()]),
            C::CurrentCatalog => string_plan("current_catalog()", vec![self.current_catalog()]),
            C::SetCurrentDatabase { database } => {
                let parts: Vec<String> = database.into();
                let name = self.normalize(&parts.join("."));
                if self.schema_provider(&name).is_none() {
                    return Err(PlanError::analysis(format!(
                        "[SCHEMA_NOT_FOUND] The schema `{name}` cannot be found."
                    )));
                }
                self.ctx
                    .state_ref()
                    .write()
                    .config_mut()
                    .options_mut()
                    .catalog
                    .default_schema = name;
                empty_plan()
            }
            C::SetCurrentCatalog { catalog } => {
                let name = self.normalize(catalog.as_ref());
                if self.ctx.catalog(&name).is_none() {
                    return Err(PlanError::analysis(format!("catalog not found: {name}")));
                }
                self.ctx
                    .state_ref()
                    .write()
                    .config_mut()
                    .options_mut()
                    .catalog
                    .default_catalog = name;
                empty_plan()
            }
            C::ListCatalogs { pattern } => {
                let names: Vec<String> = self
                    .ctx
                    .catalog_names()
                    .into_iter()
                    .filter(|n| matches_pattern(n, pattern.as_deref()))
                    .collect();
                let n = names.len();
                record_plan(vec![
                    ("name", string_array(names)),
                    ("description", null_strings(n)),
                ])
            }
            C::ListDatabases {
                qualifier: _,
                pattern,
            } => {
                let catalog = self.current_catalog();
                let names: Vec<String> = self
                    .ctx
                    .catalog(&catalog)
                    .map(|c| c.schema_names())
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|n| matches_pattern(n, pattern.as_deref()))
                    .collect();
                let n = names.len();
                record_plan(vec![
                    ("name", string_array(names)),
                    ("catalog", string_array(vec![catalog; n])),
                    ("description", null_strings(n)),
                    ("locationUri", null_strings(n)),
                ])
            }
            C::GetDatabase { database } => {
                let parts: Vec<String> = database.into();
                let name = self.normalize(&parts.join("."));
                if self.schema_provider(&name).is_none() {
                    return Err(PlanError::analysis(format!(
                        "[SCHEMA_NOT_FOUND] The schema `{name}` cannot be found."
                    )));
                }
                record_plan(vec![
                    ("name", string_array(vec![name])),
                    ("catalog", string_array(vec![self.current_catalog()])),
                    ("description", null_strings(1)),
                    ("locationUri", null_strings(1)),
                ])
            }
            C::DatabaseExists { database } => {
                let parts: Vec<String> = database.into();
                let name = self.normalize(&parts.join("."));
                bool_plan("result", self.schema_provider(&name).is_some())
            }
            C::ListTables { database, pattern }
            | C::ShowTables { database, pattern }
            | C::ListViews { database, pattern } => {
                let database = database
                    .map(|d| {
                        let parts: Vec<String> = d.into();
                        self.normalize(&parts.join("."))
                    })
                    .unwrap_or_else(|| self.current_database());
                self.list_tables(&database, pattern.as_deref())
            }
            C::GetTable { table } => {
                let parts: Vec<String> = table.into();
                let reference = self.table_reference(&parts)?;
                if !self.ctx.table_exist(reference.clone())? {
                    return Err(PlanError::analysis(format!(
                        "[TABLE_OR_VIEW_NOT_FOUND] The table or view `{}` cannot be found.",
                        parts.join(".")
                    )));
                }
                let name = reference.table().to_string();
                let database = reference
                    .schema()
                    .map(|x| x.to_string())
                    .unwrap_or_else(|| self.current_database());
                self.table_rows(vec![(name, database)])
            }
            C::TableExists { table } => {
                let parts: Vec<String> = table.into();
                let reference = self.table_reference(&parts)?;
                bool_plan("result", self.ctx.table_exist(reference).unwrap_or(false))
            }
            C::ListColumns { table } => {
                let parts: Vec<String> = table.into();
                let plan = self.resolve_table(&parts, state).await?;
                let schema = plan.schema().clone();
                let n = schema.fields().len();
                let mut types = vec![];
                for field in schema.fields() {
                    types.push(
                        self.formatter()
                            .data_type_to_simple_string(field.data_type())?,
                    );
                }
                record_plan(vec![
                    (
                        "name",
                        string_array(schema.fields().iter().map(|f| f.name().clone()).collect()),
                    ),
                    ("description", null_strings(n)),
                    ("dataType", string_array(types)),
                    (
                        "nullable",
                        Arc::new(BooleanArray::from(
                            schema
                                .fields()
                                .iter()
                                .map(|f| f.is_nullable())
                                .collect::<Vec<_>>(),
                        )) as ArrayRef,
                    ),
                    (
                        "isPartition",
                        Arc::new(BooleanArray::from(vec![false; n])) as ArrayRef,
                    ),
                    (
                        "isBucket",
                        Arc::new(BooleanArray::from(vec![false; n])) as ArrayRef,
                    ),
                    (
                        "isCluster",
                        Arc::new(BooleanArray::from(vec![false; n])) as ArrayRef,
                    ),
                ])
            }
            C::ListFunctions {
                database: _,
                pattern,
            }
            | C::ShowFunctions {
                database: _,
                pattern,
                ..
            } => {
                let state_ref = self.ctx.state();
                let mut names: Vec<String> = state_ref
                    .scalar_functions()
                    .keys()
                    .chain(state_ref.aggregate_functions().keys())
                    .chain(state_ref.window_functions().keys())
                    .filter(|n| matches_pattern(n, pattern.as_deref()))
                    .cloned()
                    .collect();
                names.sort();
                names.dedup();
                let n = names.len();
                record_plan(vec![
                    ("name", string_array(names)),
                    ("catalog", null_strings(n)),
                    ("namespace", null_strings(n)),
                    ("description", null_strings(n)),
                    ("className", string_array(vec!["datafusion".to_string(); n])),
                    (
                        "isTemporary",
                        Arc::new(BooleanArray::from(vec![true; n])) as ArrayRef,
                    ),
                ])
            }
            C::FunctionExists { function } | C::GetFunction { function } => {
                let parts: Vec<String> = function.into();
                let name = parts.last().cloned().unwrap_or_default().to_lowercase();
                let state_ref = self.ctx.state();
                let exists = state_ref.scalar_functions().contains_key(&name)
                    || state_ref.aggregate_functions().contains_key(&name)
                    || state_ref.window_functions().contains_key(&name);
                bool_plan("result", exists)
            }
            C::CreateDatabase {
                database,
                definition,
            } => {
                let parts: Vec<String> = database.into();
                let name = self.normalize(&parts.join("."));
                if self.schema_provider(&name).is_some() {
                    if definition.if_not_exists {
                        return empty_plan();
                    }
                    return Err(PlanError::analysis(format!(
                        "[SCHEMA_ALREADY_EXISTS] Cannot create schema `{name}` because it already exists."
                    )));
                }
                let catalog = self.current_catalog();
                self.ctx
                    .catalog(&catalog)
                    .ok_or_else(|| PlanError::internal("current catalog not found"))?
                    .register_schema(&name, Arc::new(MemorySchemaProvider::new()))?;
                empty_plan()
            }
            C::DropDatabase {
                database,
                if_exists,
                cascade,
            } => {
                let parts: Vec<String> = database.into();
                let name = self.normalize(&parts.join("."));
                let catalog = self.current_catalog();
                let catalog = self
                    .ctx
                    .catalog(&catalog)
                    .ok_or_else(|| PlanError::internal("current catalog not found"))?;
                match catalog.deregister_schema(&name, cascade)? {
                    Some(_) => empty_plan(),
                    None if if_exists => empty_plan(),
                    None => Err(PlanError::analysis(format!(
                        "[SCHEMA_NOT_FOUND] The schema `{name}` cannot be found."
                    ))),
                }
            }
            C::CreateTable { table, definition } => {
                self.create_table(table, definition, None, state).await
            }
            C::CreateTableAsSelect {
                table,
                definition,
                query,
            } => {
                self.create_table(table, definition, Some(*query), state)
                    .await
            }
            C::InsertInto {
                input,
                table,
                mode,
                partition: _,
                if_not_exists: _,
            } => {
                let input = self.resolve_query_plan(*input, state).await?;
                let parts: Vec<String> = table.into();
                let reference = self.table_reference(&parts)?;
                let overwrite = match &mode {
                    spec::InsertMode::InsertByPosition { overwrite }
                    | spec::InsertMode::InsertByName { overwrite }
                    | spec::InsertMode::InsertByColumns { overwrite, .. } => *overwrite,
                    spec::InsertMode::Replace { .. } => {
                        return Err(PlanError::unsupported("INSERT REPLACE"));
                    }
                };
                let input = self.align_to_table(input, &reference, &mode).await?;
                self.insert_into(input, reference, overwrite).await?;
                empty_plan()
            }
            C::Write(write) => {
                self.resolve_write(write, state).await?;
                empty_plan()
            }
            C::WriteTo(write) => {
                self.resolve_write_to(write, state).await?;
                empty_plan()
            }
            C::IsCached { .. } => bool_plan("result", false),
            C::CacheTable { .. }
            | C::UncacheTable { .. }
            | C::ClearCache
            | C::RefreshTable { .. }
            | C::RefreshByPath { .. }
            | C::RecoverPartitions { .. }
            | C::AnalyzeTable { .. }
            | C::AnalyzeTables { .. }
            | C::RefreshFunction { .. } => empty_plan(),
            C::SetVariable { variable, value } => {
                // Handled by the config manager for Spark configuration keys.
                if variable.starts_with("datafusion.") {
                    self.ctx
                        .state_ref()
                        .write()
                        .config_mut()
                        .options_mut()
                        .set(&variable, &value)?;
                }
                empty_plan()
            }
            C::ResetVariable { variable } => {
                if let Some(variable) = variable
                    && variable.starts_with("datafusion.")
                {
                    let default = datafusion::config::ConfigOptions::default()
                        .entries()
                        .into_iter()
                        .find(|e| e.key == variable)
                        .and_then(|e| e.value);
                    if let Some(default) = default {
                        self.ctx
                            .state_ref()
                            .write()
                            .config_mut()
                            .options_mut()
                            .set(&variable, &default)?;
                    }
                }
                empty_plan()
            }
            C::DescribeQuery { query } => {
                let plan = self.resolve_query_plan(*query, state).await?;
                self.describe_schema(plan.schema())
            }
            C::DescribeTable { table, .. } => {
                let parts: Vec<String> = table.into();
                let plan = self.resolve_table(&parts, state).await?;
                self.describe_schema(plan.schema())
            }
            C::TruncateTable { .. } => Err(PlanError::unsupported("TRUNCATE TABLE")),
            C::RegisterFunction(_) | C::RegisterTableFunction(_) => Err(PlanError::unsupported(
                "registering Python/Scala user-defined functions",
            )),
            C::DropFunction { .. } => Err(PlanError::unsupported("DROP FUNCTION")),
            C::WriteStream(_) => Err(PlanError::unsupported("streaming write")),
            C::RemoteCheckpoint { .. } => Err(PlanError::unsupported("checkpoint")),
            C::MergeInto(_) | C::Update { .. } | C::Delete { .. } => Err(PlanError::unsupported(
                "MERGE/UPDATE/DELETE require a lakehouse table format",
            )),
            other => Err(PlanError::unsupported(format!(
                "command: {}",
                command_name(&other)
            ))),
        }
    }

    fn normalize(&self, name: &str) -> String {
        if self.config.case_sensitive {
            name.to_string()
        } else {
            name.to_lowercase()
        }
    }

    fn current_database(&self) -> String {
        self.ctx
            .state()
            .config()
            .options()
            .catalog
            .default_schema
            .clone()
    }

    fn current_catalog(&self) -> String {
        self.ctx
            .state()
            .config()
            .options()
            .catalog
            .default_catalog
            .clone()
    }

    fn schema_provider(&self, name: &str) -> Option<Arc<dyn SchemaProvider>> {
        self.ctx
            .catalog(&self.current_catalog())
            .and_then(|c| c.schema(name))
    }

    fn ensure_global_temp_database(&self) -> PlanResult<()> {
        if self.schema_provider(GLOBAL_TEMP_DATABASE).is_none() {
            let catalog = self.current_catalog();
            self.ctx
                .catalog(&catalog)
                .ok_or_else(|| PlanError::internal("current catalog not found"))?
                .register_schema(GLOBAL_TEMP_DATABASE, Arc::new(MemorySchemaProvider::new()))?;
        }
        Ok(())
    }

    fn register_view(
        &self,
        reference: TableReference,
        plan: LogicalPlan,
        replace: bool,
        if_not_exists: bool,
    ) -> PlanResult<()> {
        if self.ctx.table_exist(reference.clone())? {
            if if_not_exists {
                return Ok(());
            }
            if !replace {
                return Err(PlanError::analysis(format!(
                    "[TEMP_TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create the temporary view `{reference}` because it already exists."
                )));
            }
            self.ctx.deregister_table(reference.clone())?;
        }
        let view = ViewTable::new(plan, None);
        self.ctx.register_table(reference, Arc::new(view))?;
        Ok(())
    }

    fn rename_view_columns(
        &self,
        plan: LogicalPlan,
        columns: Vec<spec::ViewColumnDefinition>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        if columns.len() != plan.schema().fields().len() {
            return Err(PlanError::analysis(
                "number of view columns does not match the query",
            ));
        }
        let exprs = plan
            .schema()
            .columns()
            .into_iter()
            .zip(columns)
            .map(|(c, d)| {
                crate::resolver::expression::NamedExpr::new(
                    vec![d.name],
                    datafusion::logical_expr::Expr::Column(c),
                )
            })
            .collect();
        self.project_named(plan, exprs, state)
    }

    fn list_tables(&self, database: &str, pattern: Option<&str>) -> PlanResult<LogicalPlan> {
        let mut rows = vec![];
        if let Some(schema) = self.schema_provider(database) {
            for name in schema.table_names() {
                if matches_pattern(&name, pattern) {
                    rows.push((name, database.to_string()));
                }
            }
        }
        if database != GLOBAL_TEMP_DATABASE {
            // temporary views live in the default schema of the default catalog
            let default_db = self.current_database();
            if database != default_db
                && let Some(schema) = self.schema_provider(&default_db)
            {
                for name in schema.table_names() {
                    if matches_pattern(&name, pattern) {
                        rows.push((name, default_db.clone()));
                    }
                }
            }
        }
        rows.sort();
        self.table_rows(rows)
    }

    fn table_rows(&self, rows: Vec<(String, String)>) -> PlanResult<LogicalPlan> {
        let n = rows.len();
        let catalog = self.current_catalog();
        let mut namespace = ListBuilder::new(StringBuilder::new());
        for (_, database) in &rows {
            namespace.values().append_value(database);
            namespace.append(true);
        }
        record_plan(vec![
            (
                "name",
                string_array(rows.iter().map(|(n, _)| n.clone()).collect()),
            ),
            ("catalog", string_array(vec![catalog; n])),
            ("namespace", Arc::new(namespace.finish()) as ArrayRef),
            ("description", null_strings(n)),
            ("tableType", string_array(vec!["TEMPORARY".to_string(); n])),
            (
                "isTemporary",
                Arc::new(BooleanArray::from(vec![true; n])) as ArrayRef,
            ),
        ])
    }

    fn describe_schema(&self, schema: &DFSchema) -> PlanResult<LogicalPlan> {
        let mut names = vec![];
        let mut types = vec![];
        for field in schema.fields() {
            names.push(field.name().clone());
            types.push(
                self.formatter()
                    .data_type_to_simple_string(field.data_type())?,
            );
        }
        let n = names.len();
        record_plan(vec![
            ("col_name", string_array(names)),
            ("data_type", string_array(types)),
            ("comment", null_strings(n)),
        ])
    }

    async fn create_table(
        &self,
        table: spec::ObjectName,
        definition: spec::TableDefinition,
        query: Option<spec::QueryPlan>,
        state: &mut PlanResolverState,
    ) -> PlanResult<LogicalPlan> {
        let spec::TableDefinition {
            columns,
            location,
            file_format,
            mode,
            options,
            ..
        } = definition;
        let parts: Vec<String> = table.into();
        let reference = self.table_reference(&parts)?;
        if self.ctx.table_exist(reference.clone())? {
            match mode {
                spec::CreateTableMode::CreateIfNotExists => return empty_plan(),
                spec::CreateTableMode::Create => {
                    return Err(PlanError::analysis(format!(
                        "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `{}` because it already exists.",
                        parts.join(".")
                    )));
                }
                spec::CreateTableMode::CreateOrReplace | spec::CreateTableMode::Replace => {
                    self.ctx.deregister_table(reference.clone())?;
                }
            }
        }
        let input = match query {
            Some(query) => Some(self.resolve_query_plan(query, state).await?),
            None => None,
        };
        let schema: SchemaRef = match &input {
            Some(plan) => Arc::new(plan.schema().as_arrow().clone()),
            None => {
                let fields = columns
                    .iter()
                    .map(|c| {
                        Ok(Field::new(
                            c.name.clone(),
                            self.resolve_data_type(&c.data_type, state)?,
                            c.nullable,
                        ))
                    })
                    .collect::<PlanResult<Vec<_>>>()?;
                Arc::new(Schema::new(fields))
            }
        };
        let format = match file_format {
            Some(spec::TableFileFormat::General { format }) => Some(format.to_lowercase()),
            Some(spec::TableFileFormat::Table { .. }) => {
                return Err(PlanError::unsupported("Hive input/output formats"));
            }
            None => None,
        };
        match (location, format) {
            (None, None) => {
                // A managed in-memory table.
                let table = MemTable::try_new(schema, vec![vec![]])?;
                self.ctx
                    .register_table(reference.clone(), Arc::new(table))?;
            }
            (location, format) => {
                let format =
                    format.unwrap_or_else(|| self.config.default_table_file_format.to_lowercase());
                let location = match location {
                    Some(location) => location,
                    None => format!(
                        "{}/{}/",
                        self.config
                            .default_warehouse_directory
                            .trim_end_matches('/'),
                        reference.table()
                    ),
                };
                let location = absolute_directory(&location)?;
                std::fs::create_dir_all(&location)?;
                let options: HashMap<String, String> = options
                    .into_iter()
                    .map(|(k, v)| (k.to_lowercase(), v))
                    .collect();
                let has_files = std::fs::read_dir(&location)?.next().is_some();
                let schema = if has_files && input.is_none() && columns.is_empty() {
                    None
                } else {
                    Some(schema)
                };
                let table = self
                    .listing_table(&format, &[location], schema, &options)
                    .await?;
                self.ctx.register_table(reference.clone(), table)?;
            }
        }
        if let Some(input) = input {
            self.insert_into(input, reference, false).await?;
        }
        empty_plan()
    }

    async fn align_to_table(
        &self,
        input: LogicalPlan,
        reference: &TableReference,
        mode: &spec::InsertMode,
    ) -> PlanResult<LogicalPlan> {
        let provider = self.ctx.table_provider(reference.clone()).await?;
        let target = provider.schema();
        let input_schema = input.schema().clone();
        let exprs: Vec<datafusion::logical_expr::Expr> = match mode {
            spec::InsertMode::InsertByName { .. } => target
                .fields()
                .iter()
                .map(|f| {
                    let c = self.find_column(f.name(), &input_schema)?;
                    Ok(datafusion::logical_expr::Expr::Column(c)
                        .cast_to(f.data_type(), &input_schema)?
                        .alias(f.name()))
                })
                .collect::<PlanResult<Vec<_>>>()?,
            spec::InsertMode::InsertByColumns { columns, .. } => {
                let mut exprs = vec![];
                for f in target.fields() {
                    let position = columns
                        .iter()
                        .position(|c| c.as_ref().eq_ignore_ascii_case(f.name()));
                    let expr = match position {
                        Some(i) => {
                            let (q, field) = input_schema.qualified_field(i);
                            datafusion::logical_expr::Expr::Column(datafusion::common::Column::new(
                                q.cloned(),
                                field.name(),
                            ))
                            .cast_to(f.data_type(), &input_schema)?
                        }
                        None => datafusion::logical_expr::lit(
                            datafusion::common::ScalarValue::try_from(f.data_type())?,
                        ),
                    };
                    exprs.push(expr.alias(f.name()));
                }
                exprs
            }
            _ => {
                if target.fields().len() != input_schema.fields().len() {
                    return Err(PlanError::analysis(format!(
                        "[INSERT_COLUMN_ARITY_MISMATCH] Cannot write to `{reference}`: the target table has {} columns but the inserted data has {} columns.",
                        target.fields().len(),
                        input_schema.fields().len()
                    )));
                }
                input_schema
                    .columns()
                    .into_iter()
                    .zip(target.fields().iter())
                    .map(|(c, f)| {
                        Ok(datafusion::logical_expr::Expr::Column(c)
                            .cast_to(f.data_type(), &input_schema)?
                            .alias(f.name()))
                    })
                    .collect::<PlanResult<Vec<_>>>()?
            }
        };
        Ok(datafusion::logical_expr::LogicalPlanBuilder::from(input)
            .project(exprs)?
            .build()?)
    }

    async fn insert_into(
        &self,
        input: LogicalPlan,
        reference: TableReference,
        overwrite: bool,
    ) -> PlanResult<()> {
        let op = if overwrite {
            InsertOp::Overwrite
        } else {
            InsertOp::Append
        };
        let df = self.ctx.execute_logical_plan(input).await?;
        df.write_table(
            &reference.to_string(),
            DataFrameWriteOptions::new().with_insert_operation(op),
        )
        .await?;
        Ok(())
    }

    async fn resolve_write(
        &self,
        write: spec::Write,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        let spec::Write {
            input,
            source,
            save_type,
            mode,
            sort_columns: _,
            partitioning_columns,
            clustering_columns: _,
            bucket_by,
            options,
        } = write;
        if bucket_by.is_some() {
            return Err(PlanError::unsupported("bucketing"));
        }
        let input = self.resolve_query_plan(*input, state).await?;
        let mode = mode.unwrap_or_default();
        let format = source
            .unwrap_or_else(|| self.config.default_table_file_format.clone())
            .to_lowercase();
        let options: HashMap<String, String> = options
            .into_iter()
            .map(|(k, v)| (k.to_lowercase(), v))
            .collect();
        let schema = input.schema().clone();
        let mut partition_by = vec![];
        for expr in partitioning_columns {
            match self.resolve_expression(expr, &schema, state).await? {
                datafusion::logical_expr::Expr::Column(c) => partition_by.push(c.name),
                other => {
                    return Err(PlanError::unsupported(format!(
                        "partitioning by expression: {other}"
                    )));
                }
            }
        }
        match save_type {
            spec::SaveType::Path(path) => {
                self.write_path(input, &format, &path, mode, partition_by, &options)
                    .await
            }
            spec::SaveType::Table { table, save_method } => {
                let parts: Vec<String> = table.into();
                let reference = self.table_reference(&parts)?;
                let exists = self.ctx.table_exist(reference.clone())?;
                match save_method {
                    spec::TableSaveMethod::InsertInto => {
                        if !exists {
                            return Err(PlanError::analysis(format!(
                                "[TABLE_OR_VIEW_NOT_FOUND] The table or view `{}` cannot be found.",
                                parts.join(".")
                            )));
                        }
                        let input = self
                            .align_to_table(
                                input,
                                &reference,
                                &spec::InsertMode::InsertByPosition { overwrite: false },
                            )
                            .await?;
                        self.insert_into(input, reference, mode == spec::SaveMode::Overwrite)
                            .await
                    }
                    spec::TableSaveMethod::SaveAsTable => {
                        match (exists, &mode) {
                            (true, spec::SaveMode::ErrorIfExists) => {
                                return Err(PlanError::analysis(format!(
                                    "[TABLE_OR_VIEW_ALREADY_EXISTS] Cannot create table or view `{}` because it already exists.",
                                    parts.join(".")
                                )));
                            }
                            (true, spec::SaveMode::IgnoreIfExists) => return Ok(()),
                            (true, spec::SaveMode::Append) => {
                                let input = self
                                    .align_to_table(
                                        input,
                                        &reference,
                                        &spec::InsertMode::InsertByName { overwrite: false },
                                    )
                                    .await?;
                                return self.insert_into(input, reference, false).await;
                            }
                            (true, spec::SaveMode::Overwrite) => {
                                self.ctx.deregister_table(reference.clone())?;
                            }
                            (false, _) => {}
                        }
                        let location = format!(
                            "{}/{}/",
                            self.config
                                .default_warehouse_directory
                                .trim_end_matches('/'),
                            reference.table()
                        );
                        let location = absolute_directory(&location)?;
                        self.write_path(
                            input.clone(),
                            &format,
                            &location,
                            spec::SaveMode::Overwrite,
                            partition_by,
                            &options,
                        )
                        .await?;
                        let table = self
                            .listing_table(
                                &format,
                                &[location],
                                Some(Arc::new(input.schema().as_arrow().clone())),
                                &options,
                            )
                            .await?;
                        self.ctx.register_table(reference, table)?;
                        Ok(())
                    }
                }
            }
            spec::SaveType::Sink => Err(PlanError::unsupported("write without a path or table")),
        }
    }

    async fn write_path(
        &self,
        input: LogicalPlan,
        format: &str,
        path: &str,
        mode: spec::SaveMode,
        partition_by: Vec<String>,
        options: &HashMap<String, String>,
    ) -> PlanResult<()> {
        let local = local_path(path);
        if let Some(local) = &local
            && local.exists()
        {
            let non_empty = !local.is_dir() || std::fs::read_dir(local)?.next().is_some();
            match mode {
                spec::SaveMode::ErrorIfExists if non_empty => {
                    return Err(PlanError::analysis(format!(
                        "[PATH_ALREADY_EXISTS] Path {path} already exists. Set mode as \"overwrite\" to overwrite the existing path."
                    )));
                }
                spec::SaveMode::IgnoreIfExists if non_empty => return Ok(()),
                spec::SaveMode::Overwrite => {
                    if local.is_dir() {
                        std::fs::remove_dir_all(local)?;
                    } else {
                        std::fs::remove_file(local)?;
                    }
                }
                _ => {}
            }
        }
        let path = if path.ends_with('/') {
            path.to_string()
        } else {
            format!("{path}/")
        };
        let df = self.ctx.execute_logical_plan(input).await?;
        let write_options = DataFrameWriteOptions::new()
            .with_single_file_output(false)
            .with_partition_by(partition_by);
        match format {
            "parquet" => {
                df.write_parquet(&path, write_options, None).await?;
            }
            "csv" => {
                let mut csv = datafusion::config::CsvOptions::default().with_has_header(
                    options
                        .get("header")
                        .is_some_and(|v| v.eq_ignore_ascii_case("true")),
                );
                if let Some(d) = options
                    .get("sep")
                    .or_else(|| options.get("delimiter"))
                    .and_then(|d| d.bytes().next())
                {
                    csv = csv.with_delimiter(d);
                }
                df.write_csv(&path, write_options, Some(csv)).await?;
            }
            "json" => {
                df.write_json(&path, write_options, None).await?;
            }
            other => {
                return Err(PlanError::unsupported(format!("write format: {other}")));
            }
        }
        Ok(())
    }

    async fn resolve_write_to(
        &self,
        write: spec::WriteTo,
        state: &mut PlanResolverState,
    ) -> PlanResult<()> {
        let spec::WriteTo {
            input,
            provider,
            table,
            mode,
            partitioning_columns,
            clustering_columns,
            options,
            table_properties: _,
        } = write;
        let save_mode = match mode {
            spec::WriteToMode::Append => spec::SaveMode::Append,
            spec::WriteToMode::Create => spec::SaveMode::ErrorIfExists,
            spec::WriteToMode::CreateOrReplace
            | spec::WriteToMode::Replace
            | spec::WriteToMode::OverwritePartitions => spec::SaveMode::Overwrite,
            spec::WriteToMode::Overwrite { .. } => {
                return Err(PlanError::unsupported("conditional overwrite"));
            }
        };
        let save_method = match save_mode {
            spec::SaveMode::Append => spec::TableSaveMethod::InsertInto,
            _ => spec::TableSaveMethod::SaveAsTable,
        };
        self.resolve_write(
            spec::Write {
                input,
                source: provider,
                save_type: spec::SaveType::Table { table, save_method },
                mode: Some(save_mode),
                sort_columns: vec![],
                partitioning_columns,
                clustering_columns,
                bucket_by: None,
                options,
            },
            state,
        )
        .await
    }
}

fn empty_plan() -> PlanResult<LogicalPlan> {
    Ok(LogicalPlan::EmptyRelation(EmptyRelation {
        produce_one_row: false,
        schema: Arc::new(DFSchema::empty()),
    }))
}

fn bool_plan(name: &str, value: bool) -> PlanResult<LogicalPlan> {
    record_plan(vec![(
        name,
        Arc::new(BooleanArray::from(vec![value])) as ArrayRef,
    )])
}

fn string_array(values: Vec<String>) -> ArrayRef {
    Arc::new(StringArray::from(values))
}

fn null_strings(n: usize) -> ArrayRef {
    Arc::new(StringArray::from(vec![None::<String>; n]))
}

fn record_plan(columns: Vec<(&str, ArrayRef)>) -> PlanResult<LogicalPlan> {
    let fields = columns
        .iter()
        .map(|(name, array)| Field::new(*name, array.data_type().clone(), true))
        .collect::<Vec<_>>();
    let schema = Arc::new(Schema::new(fields));
    let batch = RecordBatch::try_new(
        schema.clone(),
        columns.into_iter().map(|(_, a)| a).collect(),
    )?;
    batches_plan(schema, vec![batch])
}

/// Matches a Spark catalog pattern (`*` wildcards, `|` alternatives), case-insensitively.
fn matches_pattern(name: &str, pattern: Option<&str>) -> bool {
    let Some(pattern) = pattern else {
        return true;
    };
    pattern.split('|').any(|p| {
        let regex = format!(
            "(?i)^{}$",
            regex::escape(p.trim())
                .replace("\\*", ".*")
                .replace('%', ".*")
        );
        regex::Regex::new(&regex)
            .map(|r| r.is_match(name))
            .unwrap_or(false)
    })
}

fn local_path(path: &str) -> Option<std::path::PathBuf> {
    if let Some(p) = path.strip_prefix("file://") {
        Some(std::path::PathBuf::from(p))
    } else if path.contains("://") {
        None
    } else {
        Some(std::path::PathBuf::from(path))
    }
}

fn absolute_directory(path: &str) -> PlanResult<String> {
    match local_path(path) {
        Some(p) => {
            let p = if p.is_absolute() {
                p
            } else {
                std::env::current_dir()?.join(p)
            };
            let mut s = p.to_string_lossy().to_string();
            if !s.ends_with('/') {
                s.push('/');
            }
            Ok(s)
        }
        None => Ok(path.to_string()),
    }
}

fn command_name(node: &spec::CommandNode) -> String {
    let debug = format!("{node:?}");
    debug
        .split(|c: char| !c.is_alphanumeric())
        .next()
        .unwrap_or("unknown")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::matches_pattern;

    #[test]
    fn test_matches_pattern() {
        assert!(matches_pattern("abc", None));
        assert!(matches_pattern("abc", Some("a*")));
        assert!(matches_pattern("ABC", Some("abc")));
        assert!(!matches_pattern("abc", Some("b*")));
        assert!(matches_pattern("abc", Some("x|abc")));
    }
}
