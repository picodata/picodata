use super::*;
use crate::ir::tree::Snapshot;

/// The local SQL of the projection `expr` from `arr_t`.
#[track_caller]
fn local_projection(expr: &str) -> String {
    let query = format!(r#"SELECT {expr} FROM "arr_t""#);
    let output = check_sql_with_snapshot(&query, vec![], Snapshot::Latest);
    let pattern = output.pattern;
    let projection = pattern
        .strip_prefix("SELECT ")
        .and_then(|rest| rest.strip_suffix(r#" as "col_1" FROM "arr_t""#))
        .unwrap_or_else(|| panic!("unexpected local SQL: {pattern}"));
    projection.to_string()
}

#[test]
fn index_chain_with_slices() {
    // An element of a map is `any`, so it can be sliced.
    let v = r#"pico_instance_health_status('i1')['k']"#;
    for (expr, local) in [
        (
            r#""b"[1:2][3]"#.to_string(),
            r#""arr_t"."b" [ $1::int : $2::int ] [ $3::int ]::int"#,
        ),
        (
            r#""b"[1:2][3:4]"#.to_string(),
            r#""arr_t"."b" [ $1::int : $2::int ] [ $3::int : $4::int ]"#,
        ),
        (
            format!("{v}[1][2:3]"),
            concat!(
                r#""pico_instance_health_status" ($1::text) [ $2::text ]"#,
                " [ $3::int ] [ $4::int : $5::int ]",
            ),
        ),
        (
            format!("{v}[1:2][3][4:5]"),
            concat!(
                r#""pico_instance_health_status" ($1::text) [ $2::text ]"#,
                " [ $3::int : $4::int ] [ $5::int ] [ $6::int : $7::int ]",
            ),
        ),
        // Tarantool needs both bounds.
        (
            r#""b"[:]"#.to_string(),
            r#""arr_t"."b" [ 0 : 9223372036854775807 ]"#,
        ),
        // Tarantool slices JSON as JSON only for a source of type JSON.
        (
            r#"'[1, 2]'::json[:0]"#.to_string(),
            r#"$1::text::json [ 0 : $2::int ]"#,
        ),
    ] {
        assert_eq!(local_projection(&expr), local, "{expr}");
    }
}
