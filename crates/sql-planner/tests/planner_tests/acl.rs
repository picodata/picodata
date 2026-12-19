//! Unit tests of the password literal in `CREATE USER` and `ALTER USER`.

use smol_str::SmolStr;
use sql::executor::engine::mock::RouterConfigurationMock;
use sql::frontend::sql::transform_into_plan;
use sql::ir::acl::AlterOption;
use sql::ir::node::acl::Acl;
use sql::ir::node::Node;

fn password_of(sql: &str) -> SmolStr {
    let metadata = RouterConfigurationMock::new();
    let plan = transform_into_plan(sql, &[], &metadata).unwrap();
    let top = plan.get_top().unwrap();
    match plan.get_node(top).unwrap() {
        Node::Acl(Acl::CreateUser(node)) => node.password.clone(),
        Node::Acl(Acl::AlterUser(node)) => match &node.alter_option {
            AlterOption::Password { password, .. } => password.clone(),
            _ => panic!("ALTER USER must set a password"),
        },
        _ => panic!("the statement must be CREATE USER or ALTER USER"),
    }
}

// The literal has four single quotes. One decode gives two single quotes.
// A second decode gives one single quote.
#[test]
fn test_create_user_password_with_quotes() {
    let sql = r#"CREATE USER "u" WITH PASSWORD 'a''''b'"#;
    assert_eq!(password_of(sql).as_str(), "a''b");
}

#[test]
fn test_alter_user_password_with_quotes() {
    let sql = r#"ALTER USER "u" WITH PASSWORD 'a''''b'"#;
    assert_eq!(password_of(sql).as_str(), "a''b");
}
