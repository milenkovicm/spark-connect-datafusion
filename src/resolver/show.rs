//! `show()` formatting and `explain()`.
//! The input is evaluated eagerly rather than through a custom logical node.
use std::sync::Arc;

use comfy_table::{
    Cell, CellAlignment, ColumnConstraint, ContentLineStyle, LineStyle, Table, TableStyle, Width,
};
use datafusion::arrow::array::{RecordBatch, StringArray};
use datafusion::arrow::compute::concat_batches;
use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::common::Result;
use datafusion::datasource::MemTable;
use datafusion::logical_expr::{LogicalPlan, LogicalPlanBuilder};
use datafusion::prelude::{SessionContext, col, lit};

use crate::common::display::{ArrayFormatter, FormatOptions};
use crate::common::utils::string::escape_meta_characters;
use crate::resolver::error::{PlanError, PlanResult};
use crate::spec;

fn truncate_string(s: &str, n: usize) -> String {
    if n == 0 || s.len() <= n {
        s.to_string()
    } else if n < 4 {
        s.chars().take(n).collect::<String>()
    } else {
        format!("{}...", s.chars().take(n - 3).collect::<String>())
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub enum ShowStringStyle {
    Default,
    Vertical,
    Html,
}

#[derive(Clone, Debug, Eq, PartialEq, Hash, PartialOrd)]
pub struct ShowStringFormat {
    style: ShowStringStyle,
    truncate: usize,
    timezone: Option<Arc<str>>,
}

impl ShowStringFormat {
    pub fn new(style: ShowStringStyle, truncate: usize) -> Self {
        Self {
            style,
            truncate,
            timezone: None,
        }
    }

    /// Renders timestamps with a timezone in `timezone`, such as Spark's session time zone.
    pub fn with_timezone(self, timezone: Option<Arc<str>>) -> Self {
        Self { timezone, ..self }
    }

    #[expect(dead_code)]
    pub fn timezone(&self) -> Option<&Arc<str>> {
        self.timezone.as_ref()
    }

    #[expect(dead_code)]
    pub fn style(&self) -> ShowStringStyle {
        self.style
    }

    #[expect(dead_code)]
    pub fn truncate(&self) -> usize {
        self.truncate
    }
}

impl ShowStringFormat {
    pub fn show(&self, batch: &RecordBatch, has_more: bool) -> Result<String> {
        match self.style {
            ShowStringStyle::Default => self.show_string(batch, has_more),
            ShowStringStyle::Vertical => self.show_vertical_string(batch, has_more),
            ShowStringStyle::Html => self.show_html(batch, has_more),
        }
    }

    fn get_formatters<'a>(&'a self, batch: &'a RecordBatch) -> Result<Vec<ArrayFormatter<'a>>> {
        let options = FormatOptions::default().with_timezone(self.timezone.as_deref());
        Ok(batch
            .columns()
            .iter()
            .map(|c| ArrayFormatter::try_new(c.as_ref(), &options))
            .collect::<std::result::Result<Vec<_>, _>>()?)
    }

    fn show_footer(&self, num_rows: usize, has_more: bool) -> String {
        match (has_more, num_rows) {
            (true, 1) => "only showing top 1 row\n".to_string(),
            (true, n) => format!("only showing top {n} rows\n"),
            _ => "".to_string(),
        }
    }

    fn show_string(&self, batch: &RecordBatch, has_more: bool) -> Result<String> {
        const MIN_COLUMN_WIDTH: u16 = 3;
        const PADDING: u16 = 0;

        let mut table = Table::new();
        table.load_style(
            TableStyle::new()
                .top_border(LineStyle::new('+', '-', '+', '+'))
                .header_lines(ContentLineStyle::new('|', '|', '|'))
                .header_separator(LineStyle::new('+', '-', '+', '+'))
                .content_lines(ContentLineStyle::new('|', '|', '|'))
                .bottom_border(LineStyle::new('+', '-', '+', '+')),
        );

        let header = batch
            .schema()
            .fields
            .iter()
            .map(|f| Cell::new(escape_meta_characters(f.name())))
            .collect::<Vec<_>>();
        table.set_header(header);

        let alignment = match self.truncate {
            0 => CellAlignment::Left,
            _ => CellAlignment::Right,
        };
        table.column_iter_mut().for_each(|c| {
            c.set_padding((PADDING, PADDING))
                .set_constraint(ColumnConstraint::LowerBoundary(Width::Fixed(
                    MIN_COLUMN_WIDTH,
                )))
                .set_cell_alignment(alignment);
        });

        let formatters = self.get_formatters(batch)?;
        for row in 0..batch.num_rows() {
            let row = formatters
                .iter()
                .map(|f| {
                    f.value(row)
                        .try_to_string()
                        .map(|s| escape_meta_characters(&s))
                        .map(|s| truncate_string(&s, self.truncate))
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            table.add_row(row);
        }
        let footer = self.show_footer(batch.num_rows(), has_more);
        let table = format!("{table}\n{footer}");
        Ok(table)
    }

    fn show_vertical_string(&self, batch: &RecordBatch, has_more: bool) -> Result<String> {
        const MIN_COLUMN_WIDTH: u16 = 3;
        const PADDING: u16 = 1;

        let mut table = Table::new();
        table.load_style(TableStyle::new().content_lines(ContentLineStyle::none().junction('|')));
        let formatters = self.get_formatters(batch)?;
        for row in 0..batch.num_rows() {
            for (formatter, field) in formatters.iter().zip(batch.schema().fields.iter()) {
                let value = formatter
                    .value(row)
                    .try_to_string()
                    .map(|s| escape_meta_characters(&s))
                    .map(|s| truncate_string(&s, self.truncate))?;
                table.add_row(vec![field.name().clone(), value]);
            }
        }
        table.column_iter_mut().for_each(|c| {
            c.set_padding((PADDING, PADDING))
                .set_constraint(ColumnConstraint::LowerBoundary(Width::Fixed(
                    MIN_COLUMN_WIDTH,
                )))
                .set_cell_alignment(CellAlignment::Left);
        });

        fn header(i: usize, width: usize) -> String {
            let value = format!("-RECORD {i}");
            format!("{value:-<width$}")
        }

        let lines = table.lines().collect::<Vec<_>>();
        let mut table = vec![];
        let num_fields = batch.schema().fields.len();
        if num_fields > 0 {
            let width = lines.iter().map(|l| l.len()).max().unwrap_or(0);
            for (i, line) in lines.into_iter().enumerate() {
                if i.is_multiple_of(num_fields) {
                    table.push(header(i / num_fields, width));
                }
                table.push(line);
            }
        } else {
            let width =
                PADDING + MIN_COLUMN_WIDTH + PADDING + 1 + PADDING + MIN_COLUMN_WIDTH + PADDING;
            for i in 0..batch.num_rows() {
                table.push(header(i, width as usize));
            }
        }
        if batch.num_rows() == 0 {
            table.push("(0 rows)".to_string());
        }
        let footer = self.show_footer(batch.num_rows(), has_more);
        let table = format!("{}\n{}", table.join("\n"), footer);
        Ok(table)
    }

    fn show_html(&self, batch: &RecordBatch, has_more: bool) -> Result<String> {
        let formatters = self.get_formatters(batch)?;
        let mut table = vec!["<table border='1'>".to_string()];
        let header = batch
            .schema()
            .fields
            .iter()
            .map(|f| format!("<th>{}</th>", html_escape::encode_text(f.name())))
            .collect::<Vec<_>>()
            .join("");
        table.push(format!("<tr>{header}</tr>"));
        for row in 0..batch.num_rows() {
            let row = formatters
                .iter()
                .map(|f| {
                    f.value(row).try_to_string().map(|s| {
                        let s = truncate_string(&s, self.truncate);
                        format!("<td>{}</td>", html_escape::encode_text(s.as_str()))
                    })
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            table.push(format!("<tr>{}</tr>", row.join("")));
        }
        table.push("</table>".to_string());
        let footer = self.show_footer(batch.num_rows(), has_more);
        let table = format!("{}\n{}", table.join("\n"), footer);
        Ok(table)
    }
}

/// Evaluates the plan and returns a plan producing a single string column with the formatted output.
pub(crate) async fn show_plan(
    ctx: &SessionContext,
    input: LogicalPlan,
    num_rows: usize,
    format: ShowStringFormat,
    output_name: &str,
) -> PlanResult<LogicalPlan> {
    let input = LogicalPlanBuilder::from(input)
        .limit(0, Some(num_rows + 1))?
        .build()?;
    let df = ctx.execute_logical_plan(input).await?;
    let schema = Arc::new(df.schema().as_arrow().clone());
    let batches = df.collect().await?;
    let batch = concat_batches(&schema, batches.iter())?;
    let has_more = batch.num_rows() > num_rows;
    let batch = batch.slice(0, batch.num_rows().min(num_rows));
    let output = format.show(&batch, has_more)?;
    string_plan(output_name, vec![output])
}

/// Returns a plan producing a single string column with the given values.
///
/// The values are inlined as a `VALUES` plan rather than scanned from a `MemTable`, so the plan
/// can also be serialized, e.g. when a Ballista query planner sends it to a remote scheduler.
pub(crate) fn string_plan(name: &str, values: Vec<String>) -> PlanResult<LogicalPlan> {
    if values.is_empty() {
        let schema = Arc::new(Schema::new(vec![Field::new(name, DataType::Utf8, false)]));
        let batch =
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(values))])?;
        return batches_plan(schema, vec![batch]);
    }
    let rows = values.into_iter().map(|v| vec![lit(v)]).collect();
    Ok(LogicalPlanBuilder::values(rows)?
        .project(vec![col("column1").alias(name)])?
        .build()?)
}

/// Returns a plan that scans the given record batches.
pub(crate) fn batches_plan(
    schema: datafusion::arrow::datatypes::SchemaRef,
    batches: Vec<RecordBatch>,
) -> PlanResult<LogicalPlan> {
    let table = MemTable::try_new(schema, vec![batches])?;
    Ok(LogicalPlanBuilder::scan(
        "__local",
        datafusion::datasource::provider_as_source(Arc::new(table)),
        None,
    )?
    .build()?)
}

pub(crate) async fn explain_plan(
    ctx: &SessionContext,
    plan: LogicalPlan,
    mode: spec::ExplainMode,
) -> PlanResult<String> {
    let (verbose, analyze) = match mode {
        spec::ExplainMode::Verbose | spec::ExplainMode::Extended => (true, false),
        spec::ExplainMode::Analyze => (false, true),
        spec::ExplainMode::Unspecified
        | spec::ExplainMode::Simple
        | spec::ExplainMode::Codegen
        | spec::ExplainMode::Cost
        | spec::ExplainMode::Formatted => (false, false),
    };
    let df = ctx
        .execute_logical_plan(plan)
        .await?
        .explain(verbose, analyze)?;
    let batches = df.collect().await?;
    let mut output = String::new();
    for batch in batches {
        let types = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| PlanError::internal("unexpected explain output"))?;
        let plans = batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .ok_or_else(|| PlanError::internal("unexpected explain output"))?;
        for i in 0..batch.num_rows() {
            output.push_str(&format!("== {} ==\n{}\n\n", types.value(i), plans.value(i)));
        }
    }
    Ok(output)
}
