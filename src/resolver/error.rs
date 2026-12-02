//! The resolver reuses [`SparkError`] as its error type so that code
//! referring to `PlanError`/`PlanResult` compiles with minimal changes.
pub use crate::error::{SparkError as PlanError, SparkResult as PlanResult};
