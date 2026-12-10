//! Fold the operator stream from the grammar into the raw expression tree.

use sql_ast_new_nodes::error::AstResult;
use sql_ast_new_nodes::expr::{BinaryOp, Expr, IsValue, Precedence, RawExpr, UnaryOp};

use crate::expr::{check_nonassoc, connect_escape, NonAssocTier, Operand};

use super::{row, Depth, Nested};

pub(super) enum Infix<'q> {
    Binary(BinaryOp),
    Between(bool, Nested<RawExpr<'q>>),
    In(bool),
    Like { negated: bool, ilike: bool },
    Similar(bool),
    Escape,
}

impl<'q> Infix<'q> {
    fn precedence(&self) -> Precedence {
        match self {
            Self::Binary(op) => op.precedence(),
            _ => Precedence::Matching,
        }
    }

    fn apply(
        self,
        left: Nested<Operand<'q>>,
        right: Nested<Operand<'q>>,
    ) -> AstResult<Nested<Operand<'q>>> {
        match self {
            Self::Binary(BinaryOp::Comparison(_)) => {
                check_nonassoc(&left.value, NonAssocTier::Comparison)?;
            }
            Self::Binary(_) | Self::Escape => {}
            _ => check_nonassoc(&left.value, NonAssocTier::Matching)?,
        }
        let mut depth = Depth(left.depth.max(right.depth));
        let rhs = right.value.expr;
        let expr = match self {
            Self::Binary(op) => Expr::binary(left.value.expr, op, rhs),
            Self::Between(negated, middle) => {
                let middle = depth.take(middle);
                Expr::between(negated, left.value.expr, middle, rhs)
            }
            Self::In(negated) => {
                let rhs = if right.value.parenthesized {
                    depth.0 = depth.0.max(right.depth + 1);
                    Expr::row(row(vec![rhs]))
                } else {
                    rhs
                };
                Expr::in_expr(negated, left.value.expr, rhs)?
            }
            Self::Like { negated, ilike } => Expr::like(negated, left.value.expr, rhs, ilike),
            Self::Similar(negated) => Expr::similar(negated, left.value.expr, rhs),
            Self::Escape => {
                // ESCAPE adds a child to the existing LIKE or SIMILAR node.
                return Depth(left.depth.max(right.depth + 1))
                    .wrap(0, || connect_escape(left.value, rhs).map(Operand::new));
            }
        };
        depth.wrap(1, || Ok(Operand::new(expr)))
    }
}

// NOT binds looser than the comparisons, a sign tighter than any infix operator.
fn prefix_precedence(op: &UnaryOp) -> Precedence {
    match op {
        UnaryOp::Not => Precedence::Not,
        _ => Precedence::UnarySign,
    }
}

// Signs are in source order. Apply them from the operand outward.
pub(super) fn apply_signs<'q>(
    signs: Vec<UnaryOp>,
    operand: Nested<Operand<'q>>,
) -> AstResult<Nested<Operand<'q>>> {
    signs.into_iter().rev().try_fold(operand, apply_prefix)
}

fn apply_prefix(operand: Nested<Operand<'_>>, op: UnaryOp) -> AstResult<Nested<Operand<'_>>> {
    operand.wrap(|operand| Ok(Operand::new(Expr::unary(op, operand.expr))))
}

enum Pending<'q> {
    Prefix(UnaryOp),
    Infix(Infix<'q>, Nested<Operand<'q>>),
}

impl Pending<'_> {
    fn precedence(&self) -> Precedence {
        match self {
            Self::Prefix(op) => prefix_precedence(op),
            Self::Infix(op, _) => op.precedence(),
        }
    }
}

// Prefix operators can be mixed on either operand. Fold them alongside infix
// operators so, for example, the IS in - NOT x IS TRUE binds inside NOT.
pub(super) struct ExprChain<'q> {
    pending: Vec<Pending<'q>>,
    right: Nested<Operand<'q>>,
}

impl<'q> ExprChain<'q> {
    pub(super) fn new(right: Nested<Operand<'q>>) -> Self {
        Self {
            pending: Vec::new(),
            right,
        }
    }

    pub(super) fn push_infix(
        &mut self,
        op: Infix<'q>,
        right: Nested<Operand<'q>>,
    ) -> AstResult<()> {
        self.reduce_through(op.precedence())?;
        let left = std::mem::replace(&mut self.right, right);
        self.pending.push(Pending::Infix(op, left));
        Ok(())
    }

    pub(super) fn apply_prefixes_and_is(
        &mut self,
        prefixes: Vec<UnaryOp>,
        tests: Vec<(bool, IsValue)>,
    ) -> AstResult<()> {
        self.pending
            .extend(prefixes.into_iter().map(Pending::Prefix));
        for (negated, value) in tests {
            self.reduce_through(Precedence::Is)?;
            let right = std::mem::take(&mut self.right.value.expr);
            self.right = Depth(self.right.depth)
                .wrap(1, || Ok(Operand::new(Expr::is(right, negated, value))))?;
        }
        Ok(())
    }

    pub(super) fn finish(mut self) -> AstResult<Nested<RawExpr<'q>>> {
        self.reduce_through(Precedence::Or)?;
        Ok(self.right.map(|operand| operand.expr))
    }

    fn reduce_through(&mut self, precedence: Precedence) -> AstResult<()> {
        while let Some(op) = self.pending.pop_if(|op| op.precedence() >= precedence) {
            let right =
                std::mem::replace(&mut self.right, Nested::leaf(Operand::new(Expr::default())));
            self.right = match op {
                Pending::Prefix(op) => apply_prefix(right, op)?,
                Pending::Infix(op, left) => op.apply(left, right)?,
            };
        }
        Ok(())
    }
}
