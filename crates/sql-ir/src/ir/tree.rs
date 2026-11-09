//! IR tree traversal module.

/// A snapshot describes the version of the plan
/// subtree to iterate over.
#[derive(Debug, Clone, Copy)]
pub enum Snapshot {
    Latest,
    Oldest,
}

pub mod and;
pub mod children;
pub mod expression;
pub mod relation;
pub mod subtree;
pub mod traversal;

#[cfg(test)]
mod tests;
