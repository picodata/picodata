#![cfg(feature = "picodata")]

use std::cell::{Cell, RefCell};
use std::rc::Rc;

use tarantool::space::{Field, Space};
use tarantool::transaction::{self, TxnId};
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
