"""
Unit tests for the result checks of the SQL test runner
(`framework.sqltester.AbstractRunner`), run against canned query results.
"""

from pathlib import Path

from framework.sqltester import AbstractRunner, SqlBlock, _run_block

import pytest


class CannedRunner(AbstractRunner):
    def __init__(self, rows: list):
        self.rows = rows

    def run_query(self, query, params=None):
        return self.rows


def check_unordered(rows: list, expected: list):
    _, do_check = CannedRunner(rows).do_execsql("SELECT", expected)
    do_check()


def test_unordered_rows_in_any_order_pass():
    check_unordered([[2, "b"], [1, "a"]], [1, "a", 2, "b"])


def test_unordered_no_rows_and_empty_expectation_pass():
    check_unordered([], [])


def test_unordered_no_rows_fail_a_nonempty_expectation():
    with pytest.raises(AssertionError, match="no rows"):
        check_unordered([], [1, "a"])


def test_unordered_expectation_not_split_into_rows_fails():
    with pytest.raises(AssertionError, match="rows of 2"):
        check_unordered([[1, "a"]], [1, "a", 2])


def run_block(rows: list, expected: list, is_exact: bool):
    block = SqlBlock(
        file=Path("canned.sql"),
        name="canned",
        line=1,
        # A block holds whole statements: the runner splits them by `;`.
        query="SELECT 1;",
        params=None,
        expected=expected,
        is_exact=is_exact,
        error=None,
        span=None,
        is_explain=False,
        skipped_for=frozenset(),
    )
    _run_block(CannedRunner(rows), block)


# An empty EXPECTED or UNORDERED body is an expectation of no rows, not the
# lack of one: the block must not take the path of a block without a body.
@pytest.mark.parametrize("is_exact", [True, False], ids=["expected", "unordered"])
def test_block_with_an_empty_expectation_fails_a_row(is_exact: bool):
    with pytest.raises(AssertionError):
        run_block([[1]], [], is_exact)


@pytest.mark.parametrize("is_exact", [True, False], ids=["expected", "unordered"])
def test_block_with_an_empty_expectation_passes_no_rows(is_exact: bool):
    run_block([], [], is_exact)
