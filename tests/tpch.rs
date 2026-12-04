//! Checks that every TPC-H query in `tests/tpch/q*.sql` can be planned and executed.
//!
//! Each query runs through the same path as a Spark Connect `SqlCommand`:
//! Spark SQL -> `spec::Plan` -> DataFusion logical plan -> physical plan -> collect.
//! Results are not validated.
//!
//! Every query runs in its own child process (this test binary re-invoked with
//! `TPCH_CHILD_QUERY=<n>`), so a query that aborts the process (e.g. a stack overflow) fails
//! only its own test. The query runs on a tokio worker thread with the default stack size,
//! like in the server.
//!
//! By default the tables are empty in-memory tables with the TPC-H schema. Set `TPCH_DATA` to a
//! directory with one parquet sub-directory per table to run on real data:
//!
//! ```bash
//! cargo test --test tpch                 # all queries
//! cargo test --test tpch q02             # one query
//! TPCH_DATA=/path/to/tpch-sf1 cargo test --release --test tpch
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use std::path::{Path, PathBuf};
use std::process::Command;
use std::sync::Arc;

use datafusion::arrow::datatypes::{DataType, Field, Schema};
use datafusion::datasource::MemTable;
use datafusion::physical_plan::collect;
use datafusion::prelude::{ParquetReadOptions, SessionContext};
use spark_connect_datafusion::resolver::config::ResolverConfig;
use spark_connect_datafusion::resolver::resolve_and_execute_plan;
use spark_connect_datafusion::session_manager::{SessionManager, SessionManagerOptions};
use spark_connect_datafusion::spark::connect::{Relation, Sql, relation};
use spark_connect_datafusion::spec;

const CHILD_ENV: &str = "TPCH_CHILD_QUERY";

fn query_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests")
        .join("tpch")
}

/// Finds `q<n>.sql` (case-insensitive).
fn query_file(n: u32) -> Option<PathBuf> {
    let wanted = format!("q{n}.sql");
    std::fs::read_dir(query_dir())
        .ok()?
        .filter_map(Result::ok)
        .map(|e| e.path())
        .find(|p| {
            p.file_name()
                .and_then(|f| f.to_str())
                .is_some_and(|f| f.eq_ignore_ascii_case(&wanted))
        })
}

fn table_schemas() -> Vec<(&'static str, Schema)> {
    use DataType::{Date32, Int32, Int64, Utf8};
    let money = DataType::Decimal128(15, 2);
    let f = |name: &str, dt: &DataType| Field::new(name, dt.clone(), false);
    vec![
        (
            "customer",
            Schema::new(vec![
                f("c_custkey", &Int64),
                f("c_name", &Utf8),
                f("c_address", &Utf8),
                f("c_nationkey", &Int64),
                f("c_phone", &Utf8),
                f("c_acctbal", &money),
                f("c_mktsegment", &Utf8),
                f("c_comment", &Utf8),
            ]),
        ),
        (
            "lineitem",
            Schema::new(vec![
                f("l_orderkey", &Int64),
                f("l_partkey", &Int64),
                f("l_suppkey", &Int64),
                f("l_linenumber", &Int32),
                f("l_quantity", &money),
                f("l_extendedprice", &money),
                f("l_discount", &money),
                f("l_tax", &money),
                f("l_returnflag", &Utf8),
                f("l_linestatus", &Utf8),
                f("l_shipdate", &Date32),
                f("l_commitdate", &Date32),
                f("l_receiptdate", &Date32),
                f("l_shipinstruct", &Utf8),
                f("l_shipmode", &Utf8),
                f("l_comment", &Utf8),
            ]),
        ),
        (
            "nation",
            Schema::new(vec![
                f("n_nationkey", &Int64),
                f("n_name", &Utf8),
                f("n_regionkey", &Int64),
                f("n_comment", &Utf8),
            ]),
        ),
        (
            "orders",
            Schema::new(vec![
                f("o_orderkey", &Int64),
                f("o_custkey", &Int64),
                f("o_orderstatus", &Utf8),
                f("o_totalprice", &money),
                f("o_orderdate", &Date32),
                f("o_orderpriority", &Utf8),
                f("o_clerk", &Utf8),
                f("o_shippriority", &Int32),
                f("o_comment", &Utf8),
            ]),
        ),
        (
            "part",
            Schema::new(vec![
                f("p_partkey", &Int64),
                f("p_name", &Utf8),
                f("p_mfgr", &Utf8),
                f("p_brand", &Utf8),
                f("p_type", &Utf8),
                f("p_size", &Int32),
                f("p_container", &Utf8),
                f("p_retailprice", &money),
                f("p_comment", &Utf8),
            ]),
        ),
        (
            "partsupp",
            Schema::new(vec![
                f("ps_partkey", &Int64),
                f("ps_suppkey", &Int64),
                f("ps_availqty", &Int32),
                f("ps_supplycost", &money),
                f("ps_comment", &Utf8),
            ]),
        ),
        (
            "region",
            Schema::new(vec![
                f("r_regionkey", &Int64),
                f("r_name", &Utf8),
                f("r_comment", &Utf8),
            ]),
        ),
        (
            "supplier",
            Schema::new(vec![
                f("s_suppkey", &Int64),
                f("s_name", &Utf8),
                f("s_address", &Utf8),
                f("s_nationkey", &Int64),
                f("s_phone", &Utf8),
                f("s_acctbal", &money),
                f("s_comment", &Utf8),
            ]),
        ),
    ]
}

async fn register_tables(ctx: &SessionContext) {
    let data_dir = std::env::var_os("TPCH_DATA").map(PathBuf::from);
    for (name, schema) in table_schemas() {
        match &data_dir {
            Some(dir) => {
                let path = format!("{}/", dir.join(name).display());
                ctx.register_parquet(name, &path, ParquetReadOptions::default())
                    .await
                    .unwrap_or_else(|e| panic!("cannot register {name} from {path}: {e}"));
            }
            None => {
                let table = MemTable::try_new(Arc::new(schema), vec![vec![]]).unwrap();
                ctx.register_table(name, Arc::new(table)).unwrap();
            }
        }
    }
}

/// Splits a script on `;` outside string literals and drops empty statements.
fn split_statements(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut buf = String::new();
    let mut quote: Option<char> = None;
    for ch in sql.chars() {
        match quote {
            Some(q) if ch == q => quote = None,
            Some(_) => {}
            None if matches!(ch, '\'' | '"' | '`') => quote = Some(ch),
            None if ch == ';' => {
                out.push(std::mem::take(&mut buf));
                continue;
            }
            None => {}
        }
        buf.push(ch);
    }
    out.push(buf);
    out.into_iter()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

/// Rewrites that turn the TPC-H text into valid Spark SQL: Spark refuses a permanent view over
/// temporary views, so the q15 helper view must be temporary.
fn to_spark_sql(statement: &str) -> String {
    let lower = statement.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("create view") {
        let tail = &statement[statement.len() - rest.len()..];
        format!("CREATE OR REPLACE TEMPORARY VIEW{tail}")
    } else if let Some(rest) = lower.strip_prefix("drop view") {
        if rest.trim_start().starts_with("if exists") {
            statement.to_string()
        } else {
            let tail = &statement[statement.len() - rest.len()..];
            format!("DROP VIEW IF EXISTS{tail}")
        }
    } else {
        statement.to_string()
    }
}

/// Runs one statement like the server's `SqlCommand` handler and returns the row count.
async fn run_statement(ctx: &SessionContext, sql: String) -> Result<usize, String> {
    let relation = Relation {
        common: None,
        rel_type: Some(relation::RelType::Sql(Sql {
            query: sql,
            ..Default::default()
        })),
    };
    let plan = spec::Plan::try_from(relation).map_err(|e| format!("analyze: {e}"))?;
    let physical = resolve_and_execute_plan(ctx, Arc::new(ResolverConfig::default()), plan)
        .await
        .map_err(|e| format!("plan: {e}"))?;
    let batches = collect(physical, ctx.task_ctx())
        .await
        .map_err(|e| format!("execute: {e}"))?;
    Ok(batches.iter().map(|b| b.num_rows()).sum())
}

async fn run_query(n: u32) -> Result<(), String> {
    let path = query_file(n).ok_or_else(|| format!("no query file for q{n}"))?;
    let text = std::fs::read_to_string(&path).map_err(|e| e.to_string())?;
    let manager = SessionManager::new(SessionManagerOptions::default());
    let ctx = manager
        .get_or_create_session_context(format!("tpch-q{n}"), "test".to_string())
        .await
        .map_err(|e| format!("session: {e}"))?;
    register_tables(&ctx).await;
    for statement in split_statements(&text) {
        let rows = run_statement(&ctx, to_spark_sql(&statement)).await?;
        eprintln!("q{n}: {rows} row(s) from: {}", first_line(&statement));
    }
    Ok(())
}

fn first_line(s: &str) -> &str {
    s.lines().next().unwrap_or("").trim()
}

/// The worker: does nothing unless started by [`run_in_child`].
#[test]
fn tpch_child() {
    let Some(n) = std::env::var(CHILD_ENV).ok() else {
        return;
    };
    let n: u32 = n.parse().expect("query number");
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .thread_stack_size(8 * 1024 * 1024)
        .build()
        .unwrap();
    // Spawned so the query runs on a `tokio-rt-worker` thread, as in the server.
    let result = runtime
        .block_on(async move { tokio::spawn(run_query(n)).await })
        .unwrap_or_else(|e| Err(format!("task failed: {e}")));
    if let Err(e) = result {
        panic!("q{n} failed: {e}");
    }
}

/// Runs query `n` in a child process and fails with a readable reason.
fn run_in_child(n: u32) {
    if query_file(n).is_none() {
        eprintln!("skipping q{n}: no query file in {}", query_dir().display());
        return;
    }
    let exe = std::env::current_exe().unwrap();
    let output = Command::new(exe)
        .args(["--exact", "tpch_child", "--nocapture", "--test-threads=1"])
        .env(CHILD_ENV, n.to_string())
        .output()
        .unwrap();
    if output.status.success() {
        return;
    }
    let stderr = String::from_utf8_lossy(&output.stderr);
    let stdout = String::from_utf8_lossy(&output.stdout);
    let tail = |s: &str| {
        let lines: Vec<&str> = s.lines().collect();
        lines[lines.len().saturating_sub(30)..].join("\n")
    };
    let reason = match output.status.code() {
        Some(code) => format!("child exited with code {code}"),
        None => {
            #[cfg(unix)]
            {
                use std::os::unix::process::ExitStatusExt;
                match output.status.signal() {
                    Some(6) => {
                        "child killed by signal 6 (SIGABRT), likely a stack overflow".to_string()
                    }
                    Some(sig) => format!("child killed by signal {sig}"),
                    None => "child terminated abnormally".to_string(),
                }
            }
            #[cfg(not(unix))]
            {
                "child terminated abnormally".to_string()
            }
        }
    };
    panic!(
        "q{n}: {reason}\n--- stderr ---\n{}\n--- stdout ---\n{}",
        tail(&stderr),
        tail(&stdout)
    );
}

macro_rules! tpch_query {
    ($($name:ident => $n:expr),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                run_in_child($n);
            }
        )*
    };
}

tpch_query! {
    q01 => 1, q02 => 2, q03 => 3, q04 => 4, q05 => 5, q06 => 6, q07 => 7, q08 => 8,
    q09 => 9, q10 => 10, q11 => 11, q12 => 12, q13 => 13, q14 => 14, q15 => 15, q16 => 16,
    q17 => 17, q18 => 18, q19 => 19, q20 => 20, q21 => 21, q22 => 22,
}

#[test]
fn test_split_and_rewrite() {
    let stmts =
        split_statements("create view v as select ';' as x;\nselect * from v;\ndrop view v;");
    assert_eq!(stmts.len(), 3);
    assert_eq!(
        to_spark_sql(&stmts[0]),
        "CREATE OR REPLACE TEMPORARY VIEW v as select ';' as x"
    );
    assert_eq!(to_spark_sql(&stmts[2]), "DROP VIEW IF EXISTS v");
}
