//! Heap-allocation profile of AST fill for the benchmark corpus and synthetic cases.
//!
//! Run with the new frontend.
//!
//! ```sh
//! cargo run --release -p sql-planner --features new_front --example ast_fill_alloc
//! ```
//!
//! Omit `--features new_front` to profile the old frontend. Set `SQL_BENCH_SYNTHETIC=1`
//! to include the synthetic cases. Pass `-- -d` to print one row per corpus query.
//!
//! Pass `-- --dump <case_name>` to write `dhat-ast_fill_alloc-<case>.json` for the
//! [DHAT viewer](https://nnethercote.github.io/dh_view/dh_view.html).

#[cfg(not(feature = "new_front"))]
use sql_frontend::frontend::sql::ast::AbstractSyntaxTree;

#[cfg(feature = "new_front")]
use sql_frontend::frontend::sql::ast_new::RawAst as AbstractSyntaxTree;

use sql_frontend::frontend::sql::Ast;

mod common;

use common::alloc_report::run;
use common::alloc_report::Profile;
use common::heap_profile::measure;
use common::heap_profile::CountingAlloc;

#[global_allocator]
static ALLOC: CountingAlloc<dhat::Alloc> = CountingAlloc(dhat::Alloc);

fn main() {
    let profile = Profile {
        new_front: cfg!(feature = "new_front"),
        example: "ast_fill_alloc",
        about: "deterministic heap-allocation profile of AST fill",
        unit: "AbstractSyntaxTree::new",
        retained: "the filled raw AST",
    };

    run(&profile, |_suite, case, recorder| {
        Some(measure(
            recorder,
            || (),
            |()| AbstractSyntaxTree::new(&case.sql).expect("corpus/synthetic SQL should parse"),
        ))
    });
}
