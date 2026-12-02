//! Spark SQL parser and analyzer.
//! The analyzer converts the SQL AST into the [`crate::spec`] intermediate representation.
pub mod analyzer;
pub mod parser;
