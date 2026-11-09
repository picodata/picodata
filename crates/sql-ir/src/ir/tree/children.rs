use std::{slice, vec};

use crate::ir::node::NodeId;
use crate::ir::operator::{OrderByElement, OrderByEntity};

/// The child ids of one node, in traversal order.
///
/// The constructors match the node once; `next()` only steps through the
/// borrowed ids.
#[derive(Debug)]
pub enum ChildIds<'n> {
    /// A leaf. About half of the plan nodes are leaves, so this case writes
    /// only the tag.
    Empty,
    /// `current`, then the slices of `rest` in order. The constructor drops
    /// empty slices, so an empty `rest[0]` ends the ids.
    Slices {
        current: slice::Iter<'n, NodeId>,
        rest: [&'n [NodeId]; 2],
    },
    /// The child of `OrderBy`, then the expressions of its elements. An
    /// element can be a position, so the ids are not a slice.
    OrderBy {
        child: Option<NodeId>,
        elements: slice::Iter<'n, OrderByElement>,
    },
    /// `Case` and `Window` keep their ids in pairs or in optional parts.
    Owned(vec::IntoIter<NodeId>),
}

impl<'n> ChildIds<'n> {
    #[must_use]
    pub fn empty() -> Self {
        Self::Empty
    }

    #[must_use]
    pub fn one(id: &'n NodeId) -> Self {
        Self::Slices {
            current: slice::from_ref(id).iter(),
            rest: [&[], &[]],
        }
    }

    #[must_use]
    pub fn two(first: &'n NodeId, second: &'n NodeId) -> Self {
        Self::Slices {
            current: slice::from_ref(first).iter(),
            rest: [slice::from_ref(second), &[]],
        }
    }

    #[must_use]
    pub fn slices(a: &'n [NodeId], b: &'n [NodeId], c: &'n [NodeId]) -> Self {
        let (current, rest) = match (a.is_empty(), b.is_empty()) {
            (false, false) => (a, [b, c]),
            (false, true) => (a, [c, &[][..]]),
            (true, false) => (b, [c, &[][..]]),
            (true, true) => (c, [&[][..], &[][..]]),
        };
        if current.is_empty() {
            return Self::Empty;
        }
        Self::Slices {
            current: current.iter(),
            rest,
        }
    }

    #[must_use]
    pub fn order_by(child: NodeId, elements: &'n [OrderByElement]) -> Self {
        Self::OrderBy {
            child: Some(child),
            elements: elements.iter(),
        }
    }

    #[must_use]
    pub fn owned(ids: Vec<NodeId>) -> Self {
        Self::Owned(ids.into_iter())
    }
}

impl Iterator for ChildIds<'_> {
    type Item = NodeId;

    #[inline]
    fn next(&mut self) -> Option<NodeId> {
        match self {
            Self::Empty => None,
            Self::Slices { current, rest } => {
                if let Some(id) = current.next() {
                    return Some(*id);
                }
                let [next, last] = *rest;
                let (first, tail) = next.split_first()?;
                *current = tail.iter();
                *rest = [last, &[]];
                Some(*first)
            }
            Self::OrderBy { child, elements } => child.take().or_else(|| {
                elements.find_map(|element| match element.entity {
                    OrderByEntity::Expression { expr_id } => Some(expr_id),
                    OrderByEntity::Index { .. } => None,
                })
            }),
            Self::Owned(ids) => ids.next(),
        }
    }

    #[inline]
    fn size_hint(&self) -> (usize, Option<usize>) {
        match self {
            Self::Empty => (0, Some(0)),
            Self::Slices { current, rest } => {
                let len = current.len() + rest[0].len() + rest[1].len();
                (len, Some(len))
            }
            Self::OrderBy { child, elements } => {
                let child = usize::from(child.is_some());
                (child, Some(child + elements.len()))
            }
            Self::Owned(ids) => ids.size_hint(),
        }
    }
}
