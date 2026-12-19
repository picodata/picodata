//! Whitebox tests of the SQL planning pipeline.
//!
//! These suites live in the facade crate because they parse SQL text
//! end-to-end: they need the frontend, the executor's mock router and
//! the IR at the same time. Purely IR-local unit tests stay in sql-ir.
//!
//! The `mock` feature is always enabled here via the crate's
//! self-referential dev-dependency.

mod acl;
mod block_pattern;
mod distribution;
mod ir_helpers;
mod plugin;
// Removed with `sql_predicate_propagation`: the tests of its off mode.
mod propagation_off;
mod redistribution;
mod subtree_cloner;
mod transformation;
