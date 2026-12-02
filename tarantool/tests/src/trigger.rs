#![cfg(feature = "picodata")]

use std::cell::{Cell, RefCell};
use std::rc::Rc;
use std::time::Duration;

use tarantool::error::TarantoolErrorCode;
use tarantool::fiber;
use tarantool::space::{Field, Space};
use tarantool::transaction::{self, TxnEvent, TxnId, TxnStmt};
use tarantool::trigger::{ReplaceEvent, TriggerGuard};
use tarantool::tuple::Tuple;

use crate::common::{capture_value, DropCounter};

type Row = (u32, String);

/// A new empty memtx space with the fields (id unsigned, text string).
fn new_space(name: &str) -> Space {
    if let Some(old) = Space::find(name) {
        old.drop().unwrap();
    }
    let space = Space::builder(name)
        .field(Field::unsigned("id"))
        .field(Field::string("text"))
        .create()
        .unwrap();
    space.index_builder("pk").part("id").create().unwrap();
    space
}

fn row(t: Option<&Tuple>) -> Option<Row> {
    t.map(|t| t.decode().unwrap())
}

fn some_row(id: u32, text: &str) -> Option<Row> {
    Some((id, text.to_string()))
}

fn lua_exec(code: &str) {
    tarantool::lua_state().exec(code).unwrap();
}

#[tarantool::test]
fn on_replace_gets_old_and_new_tuple() {
    let space = new_space("trg_old_new");
    let seen = Rc::new(RefCell::new(vec![]));
    let guard = space
        .on_replace({
            let seen = seen.clone();
            move |e: &ReplaceEvent| {
                seen.borrow_mut()
                    .push((e.space_id(), row(e.old_tuple()), row(e.new_tuple())));
            }
        })
        .unwrap();

    space.insert(&(1, "a")).unwrap();
    space.replace(&(1, "b")).unwrap();
    space.delete(&(1,)).unwrap();
    // A delete of a key that does not exist changes nothing: no call.
    space.delete(&(1,)).unwrap();

    let id = space.id();
    assert_eq!(
        *seen.borrow(),
        [
            (id, None, some_row(1, "a")),
            (id, some_row(1, "a"), some_row(1, "b")),
            (id, some_row(1, "b"), None),
        ]
    );
    drop(guard);
    space.drop().unwrap();
}

#[tarantool::test]
fn on_replace_txn_id_is_the_id_of_the_transaction() {
    let space = new_space("trg_txn_id");
    let seen = Rc::new(RefCell::new(vec![]));
    let guard = space
        .on_replace({
            let seen = seen.clone();
            move |e: &ReplaceEvent| seen.borrow_mut().push(e.txn_id())
        })
        .unwrap();

    assert_eq!(transaction::id(), None);
    let id = transaction::transaction(|| -> tarantool::Result<TxnId> {
        space.insert(&(1, "a"))?;
        space.insert(&(2, "b"))?;
        Ok(transaction::id().unwrap())
    })
    .unwrap();
    space.insert(&(3, "c")).unwrap();

    let seen = seen.borrow();
    assert_eq!(seen[..2], [id, id]);
    assert_ne!(seen[2], id);
    drop(guard);
    space.drop().unwrap();
}

#[tarantool::test]
fn guard_drop_removes_the_trigger() {
    let space = new_space("trg_guard_drop");
    let calls = Rc::new(Cell::new(0));
    let dropped = Rc::new(Cell::new(0));
    let guard = space
        .on_replace({
            let calls = calls.clone();
            let counter = DropCounter(dropped.clone());
            move |_: &ReplaceEvent| {
                capture_value(&counter);
                calls.set(calls.get() + 1);
            }
        })
        .unwrap();

    space.insert(&(1, "a")).unwrap();
    drop(guard);
    assert_eq!(dropped.get(), 1);
    space.insert(&(2, "b")).unwrap();
    assert_eq!(calls.get(), 1);
    space.drop().unwrap();
}

#[tarantool::test]
fn on_replace_triggers_run_newest_first() {
    let space = new_space("trg_order");
    let order = Rc::new(RefCell::new(vec![]));
    let add = |n: u32| {
        let order = order.clone();
        space
            .on_replace(move |_: &ReplaceEvent| order.borrow_mut().push(n))
            .unwrap()
    };
    let guards = [add(1), add(2), add(3)];

    space.insert(&(1, "a")).unwrap();

    assert_eq!(*order.borrow(), [3, 2, 1]);
    drop(guards);
    space.drop().unwrap();
}

#[tarantool::test]
fn trigger_added_in_a_callback_runs_from_the_next_statement() {
    let space = new_space("trg_add_in_cb");
    let added: Rc<RefCell<Vec<TriggerGuard>>> = Default::default();
    let inner_calls = Rc::new(Cell::new(0));
    let outer = space
        .on_replace({
            let added = added.clone();
            let inner_calls = inner_calls.clone();
            let space = space.clone();
            move |_: &ReplaceEvent| {
                let inner_calls = inner_calls.clone();
                let guard = space
                    .on_replace(move |_: &ReplaceEvent| inner_calls.set(inner_calls.get() + 1))
                    .unwrap();
                added.borrow_mut().push(guard);
            }
        })
        .unwrap();

    space.insert(&(1, "a")).unwrap();
    assert_eq!(inner_calls.get(), 0);
    drop(outer);
    space.insert(&(2, "b")).unwrap();
    assert_eq!(inner_calls.get(), 1);

    let guards = std::mem::take(&mut *added.borrow_mut());
    drop(guards);
    space.drop().unwrap();
}

#[tarantool::test]
fn guard_dropped_in_its_own_callback() {
    let space = new_space("trg_self_drop");
    let slot: Rc<RefCell<Option<TriggerGuard>>> = Default::default();
    let calls = Rc::new(Cell::new(0));
    let dropped = Rc::new(Cell::new(0));
    // A panic in the callback stops the process, thus record and check after.
    let dropped_in_call = Rc::new(Cell::new(None));
    let guard = space
        .on_replace({
            let slot = slot.clone();
            let calls = calls.clone();
            let dropped_in_call = dropped_in_call.clone();
            let counter = DropCounter(dropped.clone());
            move |_: &ReplaceEvent| {
                calls.set(calls.get() + 1);
                let guard = slot.borrow_mut().take();
                drop(guard);
                dropped_in_call.set(Some(counter.0.get()));
            }
        })
        .unwrap();
    *slot.borrow_mut() = Some(guard);

    space.insert(&(1, "a")).unwrap();
    // The closure was still alive after the guard drop in the call.
    assert_eq!(dropped_in_call.get(), Some(0));
    assert_eq!(dropped.get(), 1);
    space.insert(&(2, "b")).unwrap();
    assert_eq!(calls.get(), 1);
    space.drop().unwrap();
}

#[tarantool::test]
fn guard_of_another_trigger_dropped_in_a_callback() {
    let space = new_space("trg_other_drop");
    let slot: Rc<RefCell<Option<TriggerGuard>>> = Default::default();
    let other_calls = Rc::new(Cell::new(0));
    // Added first, thus runs after `dropper` in the same statement.
    let other = space
        .on_replace({
            let other_calls = other_calls.clone();
            move |_: &ReplaceEvent| other_calls.set(other_calls.get() + 1)
        })
        .unwrap();
    *slot.borrow_mut() = Some(other);
    let dropper = space
        .on_replace({
            let slot = slot.clone();
            move |_: &ReplaceEvent| {
                let guard = slot.borrow_mut().take();
                drop(guard);
            }
        })
        .unwrap();

    space.insert(&(1, "a")).unwrap();
    assert_eq!(other_calls.get(), 0);
    drop(dropper);
    space.drop().unwrap();
}

#[tarantool::test]
fn space_drop_removes_the_trigger() {
    let space = new_space("trg_space_drop");
    let calls = Rc::new(Cell::new(0));
    let dropped = Rc::new(Cell::new(0));
    let guard = space
        .on_replace({
            let calls = calls.clone();
            let counter = DropCounter(dropped.clone());
            move |_: &ReplaceEvent| {
                capture_value(&counter);
                calls.set(calls.get() + 1);
            }
        })
        .unwrap();

    space.drop().unwrap();
    // The guard still holds the closure.
    assert_eq!(dropped.get(), 0);

    // A new space with the same name has no triggers.
    let space = new_space("trg_space_drop");
    space.insert(&(1, "a")).unwrap();
    assert_eq!(calls.get(), 0);

    drop(guard);
    assert_eq!(dropped.get(), 1);
    space.drop().unwrap();
}

#[tarantool::test]
fn alter_keeps_the_trigger() {
    let space = new_space("trg_alter");
    let calls = Rc::new(Cell::new(0));
    let guard = space
        .on_replace({
            let calls = calls.clone();
            move |_: &ReplaceEvent| calls.set(calls.get() + 1)
        })
        .unwrap();

    lua_exec("box.space.trg_alter:rename('trg_alter_2')");
    lua_exec("box.space.trg_alter_2:create_index('sk', {parts = {'text'}})");
    space.insert(&(1, "a")).unwrap();

    assert_eq!(calls.get(), 1);
    drop(guard);
    space.drop().unwrap();
}

#[tarantool::test]
fn nested_dml_fires_the_triggers_of_the_other_space() {
    let parent = new_space("trg_nested_parent");
    let child = new_space("trg_nested_child");
    let ids = Rc::new(RefCell::new(vec![]));
    let parent_guard = parent
        .on_replace({
            let ids = ids.clone();
            let child = child.clone();
            move |e: &ReplaceEvent| {
                ids.borrow_mut().push(("parent", e.txn_id()));
                let (id, text): Row = e.new_tuple().unwrap().decode().unwrap();
                child.insert(&(id, text)).unwrap();
            }
        })
        .unwrap();
    let child_guard = child
        .on_replace({
            let ids = ids.clone();
            move |e: &ReplaceEvent| ids.borrow_mut().push(("child", e.txn_id()))
        })
        .unwrap();

    parent.insert(&(1, "a")).unwrap();

    assert_eq!(child.len().unwrap(), 1);
    let ids = ids.borrow();
    let names: Vec<_> = ids.iter().map(|(n, _)| *n).collect();
    assert_eq!(names, ["parent", "child"]);
    assert_eq!(ids[0].1, ids[1].1);
    drop((parent_guard, child_guard));
    parent.drop().unwrap();
    child.drop().unwrap();
}

#[tarantool::test]
fn nested_dml_too_deep_returns_an_error() {
    // s0 -> s1 -> s2 -> s3 -> s4: the top statement and 3 nested levels
    // are allowed, the insert into s4 is too deep.
    let spaces: Vec<_> = (0..5)
        .map(|i| new_space(&format!("trg_deep_{i}")))
        .collect();
    let errors = Rc::new(RefCell::new(vec![]));
    let guards: Vec<_> = (0..4)
        .map(|i| {
            let next = spaces[i + 1].clone();
            let errors = errors.clone();
            spaces[i]
                .on_replace(move |_: &ReplaceEvent| {
                    if let Err(e) = next.insert(&(1, "a")) {
                        errors.borrow_mut().push(e.to_string());
                    }
                })
                .unwrap()
        })
        .collect();

    spaces[0].insert(&(1, "a")).unwrap();

    assert_eq!(errors.borrow().len(), 1);
    assert_eq!(spaces[4].len().unwrap(), 0);
    assert_eq!(spaces[3].len().unwrap(), 1);
    drop(guards);
    for s in spaces {
        s.drop().unwrap();
    }
}

/// (space id, old, new) of each statement of the event.
fn stmt_rows(e: &TxnEvent) -> Vec<(u32, Option<Row>, Option<Row>)> {
    e.stmts()
        .map(|s| (s.space_id(), row(s.old_tuple()), row(s.new_tuple())))
        .collect()
}

#[tarantool::test]
fn on_commit_runs_once_after_the_commit() {
    let space = new_space("trg_commit");
    let ran = Rc::new(RefCell::new(vec![]));
    let dropped = Rc::new(Cell::new(0));

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    let id = transaction::id().unwrap();
    transaction::on_commit({
        let ran = ran.clone();
        let counter = DropCounter(dropped.clone());
        move |e: &TxnEvent| {
            capture_value(&counter);
            ran.borrow_mut().push(e.txn_id());
        }
    })
    .unwrap();
    assert!(ran.borrow().is_empty());
    transaction::commit().unwrap();

    assert_eq!(*ran.borrow(), [id]);
    assert_eq!(dropped.get(), 1);
    space.drop().unwrap();
}

#[tarantool::test]
fn on_commit_runs_oldest_first_and_on_rollback_newest_first() {
    // The transaction triggers of the other end do not run, but are dropped.
    let space = new_space("trg_txn_trigger_order");
    let order = Rc::new(RefCell::new(vec![]));
    let dropped = Rc::new(Cell::new(0));
    let add_all = || {
        for n in 1..=3 {
            let o = order.clone();
            let counter = DropCounter(dropped.clone());
            transaction::on_commit(move |_: &TxnEvent| {
                capture_value(&counter);
                o.borrow_mut().push(("commit", n));
            })
            .unwrap();
            let o = order.clone();
            let counter = DropCounter(dropped.clone());
            transaction::on_rollback(move |_: &TxnEvent| {
                capture_value(&counter);
                o.borrow_mut().push(("rollback", n));
            })
            .unwrap();
        }
    };

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    add_all();
    transaction::commit().unwrap();
    assert_eq!(
        *order.borrow(),
        [("commit", 1), ("commit", 2), ("commit", 3)]
    );
    assert_eq!(dropped.get(), 6);

    order.borrow_mut().clear();
    transaction::begin().unwrap();
    space.insert(&(2, "b")).unwrap();
    add_all();
    transaction::rollback().unwrap();
    assert_eq!(
        *order.borrow(),
        [("rollback", 3), ("rollback", 2), ("rollback", 1)]
    );
    assert_eq!(dropped.get(), 12);
    space.drop().unwrap();
}

thread_local! {
    static STATELESS_RUNS: RefCell<Vec<(&'static str, TxnId, usize)>> = const { RefCell::new(vec![]) };
}

fn record_stateless_run(kind: &'static str, e: &TxnEvent) {
    STATELESS_RUNS.with_borrow_mut(|r| r.push((kind, e.txn_id(), e.stmts().count())));
}

#[tarantool::test]
fn stateless_txn_triggers_run_with_the_event() {
    // Callbacks with no captures take the path with no allocation.
    let space = new_space("trg_stateless");
    let add = || {
        transaction::on_commit(|e: &TxnEvent| record_stateless_run("commit", e)).unwrap();
        transaction::on_rollback(|e: &TxnEvent| record_stateless_run("rollback", e)).unwrap();
    };

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    let id = transaction::id().unwrap();
    add();
    transaction::commit().unwrap();
    assert_eq!(STATELESS_RUNS.take(), [("commit", id, 1)]);

    transaction::begin().unwrap();
    space.insert(&(2, "b")).unwrap();
    space.insert(&(3, "c")).unwrap();
    let id = transaction::id().unwrap();
    add();
    transaction::rollback().unwrap();
    assert_eq!(STATELESS_RUNS.take(), [("rollback", id, 2)]);
    space.drop().unwrap();
}

thread_local! {
    static ZST_DROPS: Cell<usize> = const { Cell::new(0) };
}

/// A ZST with a `Drop`. A callback that captures it must be dropped also
/// when it does not run.
struct ZstDrop;

impl Drop for ZstDrop {
    fn drop(&mut self) {
        ZST_DROPS.set(ZST_DROPS.get() + 1);
    }
}

#[tarantool::test]
fn zst_txn_trigger_with_a_drop_is_dropped() {
    let space = new_space("trg_zst_drop");
    let ran = Rc::new(Cell::new(0));
    ZST_DROPS.set(0);

    for commit in [true, false] {
        transaction::begin().unwrap();
        space.insert(&(u32::from(commit), "a")).unwrap();
        let token = ZstDrop;
        let f = move |_: &TxnEvent| capture_value(&token);
        assert_eq!(std::mem::size_of_val(&f), 0);
        transaction::on_commit(f).unwrap();
        // Not a ZST: it shows that the commit ran the callbacks.
        let r = ran.clone();
        transaction::on_commit(move |_: &TxnEvent| r.set(r.get() + 1)).unwrap();
        if commit {
            transaction::commit().unwrap();
        } else {
            transaction::rollback().unwrap();
        }
    }
    assert_eq!(ran.get(), 1);
    // One drop after the run, one drop after the rollback with no run.
    assert_eq!(ZST_DROPS.get(), 2);
    space.drop().unwrap();
}

#[tarantool::test]
fn txn_trigger_outside_a_transaction_is_refused() {
    let dropped = Rc::new(Cell::new(0));
    let counter = DropCounter(dropped.clone());

    let res = transaction::on_commit(move |_: &TxnEvent| {
        capture_value(&counter);
    });

    assert_eq!(
        res.unwrap_err().error_code(),
        TarantoolErrorCode::NoTransaction as u32
    );
    assert_eq!(dropped.get(), 1);
}

#[tarantool::test]
fn txn_trigger_inside_a_txn_trigger_is_refused() {
    let space = new_space("trg_txn_trigger_in_txn_trigger");
    let results = Rc::new(RefCell::new(vec![]));

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    transaction::on_commit({
        let results = results.clone();
        move |_: &TxnEvent| {
            let r = transaction::on_commit(|_: &TxnEvent| {});
            results.borrow_mut().push(r.unwrap_err().error_code());
            let r = transaction::on_rollback(|_: &TxnEvent| {});
            results.borrow_mut().push(r.unwrap_err().error_code());
        }
    })
    .unwrap();
    transaction::commit().unwrap();

    let illegal = TarantoolErrorCode::IllegalParams as u32;
    assert_eq!(*results.borrow(), [illegal, illegal]);
    space.drop().unwrap();
}

#[tarantool::test]
fn active_id_is_the_id_of_an_active_transaction() {
    let err = transaction::active_id().unwrap_err();
    assert_eq!(err.error_code(), TarantoolErrorCode::NoTransaction as u32);

    let in_commit = Rc::new(RefCell::new(None));
    transaction::begin().unwrap();
    assert_eq!(transaction::active_id().ok(), transaction::id());
    transaction::on_commit({
        let in_commit = in_commit.clone();
        move |_: &TxnEvent| {
            let r = transaction::active_id();
            *in_commit.borrow_mut() = Some(r.unwrap_err().error_code());
        }
    })
    .unwrap();
    transaction::commit().unwrap();

    let illegal = TarantoolErrorCode::IllegalParams as u32;
    assert_eq!(*in_commit.borrow(), Some(illegal));
}

#[tarantool::test]
fn on_commit_from_a_space_trigger_runs_for_each_statement() {
    let space = new_space("trg_commit_from_replace");
    let ran = Rc::new(RefCell::new(vec![]));
    let guard = space
        .on_replace({
            let ran = ran.clone();
            move |e: &ReplaceEvent| {
                let ran = ran.clone();
                let new = row(e.new_tuple());
                transaction::on_commit(move |_: &TxnEvent| ran.borrow_mut().push(new)).unwrap();
            }
        })
        .unwrap();

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    space.insert(&(2, "b")).unwrap();
    assert!(ran.borrow().is_empty());
    transaction::commit().unwrap();

    assert_eq!(*ran.borrow(), [some_row(1, "a"), some_row(2, "b")]);
    drop(guard);
    space.drop().unwrap();
}

#[tarantool::test]
fn stmts_on_commit_are_in_execution_order() {
    let parent = new_space("trg_stmts_parent");
    let child = new_space("trg_stmts_child");
    let guard = parent
        .on_replace({
            let child = child.clone();
            move |_: &ReplaceEvent| {
                child.insert(&(9, "nested")).unwrap();
            }
        })
        .unwrap();
    let seen = Rc::new(RefCell::new(vec![]));

    transaction::begin().unwrap();
    child.insert(&(1, "x")).unwrap();
    parent.insert(&(1, "a")).unwrap();
    // Changes nothing: not in the statements.
    parent.delete(&(5,)).unwrap();
    child.replace(&(1, "y")).unwrap();
    transaction::on_commit({
        let seen = seen.clone();
        move |e: &TxnEvent| *seen.borrow_mut() = stmt_rows(e)
    })
    .unwrap();
    transaction::commit().unwrap();

    let (p, c) = (parent.id(), child.id());
    assert_eq!(
        *seen.borrow(),
        [
            (c, None, some_row(1, "x")),
            (p, None, some_row(1, "a")),
            (c, None, some_row(9, "nested")),
            (c, some_row(1, "x"), some_row(1, "y")),
        ]
    );
    drop(guard);
    parent.drop().unwrap();
    child.drop().unwrap();
}

#[tarantool::test]
fn stmts_on_rollback_are_newest_first() {
    let space = new_space("trg_stmts_rb");
    let seen = Rc::new(RefCell::new(vec![]));

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    space.insert(&(2, "b")).unwrap();
    transaction::on_rollback({
        let seen = seen.clone();
        move |e: &TxnEvent| *seen.borrow_mut() = stmt_rows(e)
    })
    .unwrap();
    transaction::rollback().unwrap();

    let id = space.id();
    assert_eq!(
        *seen.borrow(),
        [(id, None, some_row(2, "b")), (id, None, some_row(1, "a"))]
    );
    space.drop().unwrap();
}

#[tarantool::test]
fn stmts_skip_the_statements_that_were_undone() {
    let space = new_space("trg_stmts_undone");
    lua_exec(
        "box.space.trg_stmts_undone:on_replace(function(_, new)
            if new ~= nil and new[2] == 'bad' then error('rejected') end
        end)",
    );
    let seen = Rc::new(RefCell::new(vec![]));

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    lua_exec("SVP = box.savepoint()");
    space.insert(&(2, "to savepoint")).unwrap();
    lua_exec("box.rollback_to_savepoint(SVP)");
    // A trigger fails the statement, and it is undone.
    assert!(space.insert(&(3, "bad")).is_err());
    space.insert(&(4, "d")).unwrap();
    transaction::on_commit({
        let seen = seen.clone();
        move |e: &TxnEvent| *seen.borrow_mut() = stmt_rows(e)
    })
    .unwrap();
    transaction::commit().unwrap();

    let id = space.id();
    assert_eq!(
        *seen.borrow(),
        [(id, None, some_row(1, "a")), (id, None, some_row(4, "d"))]
    );
    space.drop().unwrap();
}

#[tarantool::test]
fn stmts_of_an_empty_transaction_are_empty() {
    let ran = Rc::new(Cell::new(None));

    transaction::begin().unwrap();
    transaction::on_commit({
        let ran = ran.clone();
        move |e: &TxnEvent| ran.set(Some(e.stmts().count()))
    })
    .unwrap();
    transaction::commit().unwrap();

    assert_eq!(ran.get(), Some(0));
}

#[tarantool::test]
fn abort_by_yield_runs_on_rollback_and_drops_on_commit() {
    let space = new_space("trg_abort_by_yield");
    let seen = Rc::new(RefCell::new(vec![]));
    let dropped = Rc::new(Cell::new(0));

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    transaction::on_rollback({
        let seen = seen.clone();
        move |e: &TxnEvent| *seen.borrow_mut() = stmt_rows(e)
    })
    .unwrap();
    transaction::on_commit({
        let counter = DropCounter(dropped.clone());
        move |_: &TxnEvent| {
            capture_value(&counter);
        }
    })
    .unwrap();
    fiber::sleep(Duration::ZERO);

    // The transaction triggers ended inside the yield.
    assert_eq!(*seen.borrow(), [(space.id(), None, some_row(1, "a"))]);
    assert_eq!(dropped.get(), 1);
    assert!(transaction::commit().is_err());
    transaction::rollback().unwrap();
    space.drop().unwrap();
}

#[tarantool::test]
fn stmts_can_be_kept_after_the_trigger() {
    let space = new_space("trg_keep_stmts");
    let kept: Rc<RefCell<Vec<TxnStmt>>> = Default::default();

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    transaction::on_commit({
        let kept = kept.clone();
        move |e: &TxnEvent| kept.borrow_mut().extend(e.stmts())
    })
    .unwrap();
    transaction::commit().unwrap();
    // The statement and its tuple in the space are gone. New tuples of the
    // same size use the memory again if the kept tuple was freed.
    space.truncate().unwrap();
    for i in 0..1000 {
        space.insert(&(i, "z")).unwrap();
    }

    let kept = kept.borrow();
    assert_eq!(kept.len(), 1);
    assert_eq!(row(kept[0].new_tuple()), some_row(1, "a"));
    space.drop().unwrap();
}

#[tarantool::test]
fn txn_trigger_can_add_and_remove_space_triggers() {
    let space = new_space("trg_add_in_txn_trigger");
    let slot: Rc<RefCell<Option<TriggerGuard>>> = Default::default();
    let calls = Rc::new(Cell::new(0));

    transaction::begin().unwrap();
    space.insert(&(1, "a")).unwrap();
    transaction::on_commit({
        let slot = slot.clone();
        let calls = calls.clone();
        let space = space.clone();
        move |_: &TxnEvent| {
            let calls = calls.clone();
            let guard = space
                .on_replace(move |_: &ReplaceEvent| calls.set(calls.get() + 1))
                .unwrap();
            *slot.borrow_mut() = Some(guard);
        }
    })
    .unwrap();
    transaction::commit().unwrap();
    space.insert(&(2, "b")).unwrap();
    assert_eq!(calls.get(), 1);

    transaction::begin().unwrap();
    space.insert(&(3, "c")).unwrap();
    transaction::on_commit({
        let slot = slot.clone();
        move |_: &TxnEvent| {
            let guard = slot.borrow_mut().take();
            drop(guard);
        }
    })
    .unwrap();
    transaction::commit().unwrap();
    space.insert(&(4, "d")).unwrap();

    assert_eq!(calls.get(), 2);
    assert!(slot.borrow().is_none());
    space.drop().unwrap();
}
