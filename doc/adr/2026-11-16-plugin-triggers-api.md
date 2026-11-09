status: proposed

decision-makers: @DCNick3, @funbringer

reviewers: @aensidhe, @pavel_yudin, @berezovskiy

informed: @e.dmitriev, @kostja

--------------------------------

# Safe Rust API for space and transaction triggers

This ADR replaces the trigger parts of core/picodata!2445 and
core/picodata!3913, and the prototypes core/picodata!2465 and
core/tarantool!551.

## Context and Problem Statement

Tarantool calls a trigger when a space changes (`before_replace`,
`on_replace`), or when a transaction is written to the WAL
(`on_wal_write`) and ends (`on_commit`, `on_rollback`). Picodata plugins use
these triggers to keep caches and views up to date, to wake worker
fibers, and to collect the changes of a transaction. Thus the plugins
need:

- space triggers on user spaces and on system spaces;
- transaction triggers, and a transaction id to group changes;
- writes to other spaces from inside a trigger;
- triggers that a trigger adds or removes.

Currently, tarantool lets you set a trigger only from Lua or through raw C FFI added in https://git.picodata.io/core/tarantool/-/merge_requests/302.
The `tarantool` crate does not have a native trigger API. Thus each plugin has its own glue
code: either a Rust closure in a Lua function, or using the recently added FFI directly (which requires mirring `struct trigger`). Besides obvious code duplication, the glue code has some common issues:

1. **Changes to tarantool internals might silently break plugin ABI.** A plugin interfacing with the C API currently has to mirror layout of `struct trigger`. A change to this structure (which already happened in 2022, see tarantool commit `607cb553bd`) will break plugin ABI.
2. **Overhead.** Each statement goes through LuaJIT, which incurs a non-negligible amount of overhead (core/picodata!2465 has a benchmark).

The goal is a Rust API for triggers that is safe, native (no Lua), and
that the plugins can use instead of writing their own glue code.

## Requirements
After studying what kind of triggers plugins use today and how they are used, the following requirements were identified:
| # | Requirement | Phase |
|---|---|---|
| R1 | `on_replace` trigger that can inspect the old and the new tuple, but cannot reject the write | 1 |
| R2 | Installing space triggers (`on_replace`) on both user and system spaces (both picodata and tarantool) | 1 |
| R3 | Installing several triggers on one space | 1 |
| R4 | Dynamically adding and removing triggers, potentially from another trigger | 1 |
| R5 | Executing DML from inside `on_replace`, potentially on the space the trigger is installed on | 1 |
| R6 | Installing `on_commit` and `on_rollback` triggers into a transaction both from a space trigger and from other code in a transaction | 1 |
| R7 | A unique transaction id (same for all statements of a transaction, not re-used for other TXs) | 1 |
| R8 | Get the list of effectively applied statements of the transaction in `on_commit` and `on_rollback` triggers: statements that changed data and were not undone | 1 |
| R9 | The plugin controls the life cycle of its triggers: it can remove a trigger when it no longer needs it | 1 |
| R10 | A trigger can see where a change comes from: local write, CaS trial, Raft apply, replication | 2 |
| R11 | `on_replace` trigger that can fail the statement (needs R10) | 2 |
| R12 | `before_replace` trigger that can change or reject the modification (needs R10) | 2 |

No plugin needs R11 and R12 today (rejecting or changing the modification), so they are deferred until phase 2.

## Problems and solutions

This section takes each problem in turn: where it comes from, and how the
API solves it. The API itself is in "Public API" below.

### 1. Abstract out the layout of C structs

Tarantool keeps triggers as `struct trigger` in C lists. To call Rust
directly, a plugin must put a `struct trigger` into a list. But the plugin
must not know the layout of that struct (problem 1 above).

**Solution.** Add new tarantool exports: `box_trigger_new(run, destroy, data)` and `box_trigger_delete(t)`. These would allow keeping the trigger structure on heap allocated in tarantool, so that FFI code can work with the trigger pointer as an opaque pointer.

See "Changes in Tarantool" for more details.

### 2. Clear life cycle

The two kinds of triggers live differently:

- A **space trigger** lives until someone removes it or the space is
  dropped.
- A **transaction trigger** lives until its transaction ends (commit, rollback, a failed WAL write, or an abort by yield). Then tarantool either runs it or discards it.

**Solution.** The API follows these two life cycles:

- `Space::on_replace` returns a `TriggerGuard`. When the guard is dropped,
  the trigger is removed. If the space is dropped first, dropping the guard is a
  no-op. A guard can safely handle being dropped inside its own callback.
- `transaction::on_commit` and `on_rollback` take an `FnOnce` and do not return
  a handle. The closure either runs once, or gets dropped when the
  transaction ends the other way.
  If the API returned a remove-on-drop guard here, it would be difficult to use inside an `on_replace` trigger: to make it run on commit, the user has to somehow store it outside the `on_replace` callback closure (or else it will be uninstalled the moment `on_replace` callback finishes executing).
  Not returning a guard results in a much easier to use API.

**How Rust keeps the trigger state.** The state of a space trigger (the
closure and the C trigger) is in an `Rc`. Two references keep it alive:
the guard holds one, and the C list holds one as the `data` pointer.
While a callback runs, the trampoline temporarily gets a third one to handle a guard being dropped inside a callback. The
guard drop or the space drop releases the reference of the list, and the
first of the two does it. When the last `Rc` goes, Rust deletes the C
trigger. The state of a transaction hook is in a `Box`, and the
`destroy` callback frees it. Tarantool calls `destroy` once for each hook.

### 3. Group together changes that belong to a single transaction

Some plugins collect the changes of a transaction and act on them at commit.
They need a way to identify the transaction to not install multiple `on_commit` triggers.
The `txn` pointer can be re-used between different TXs, so it cannot be used.

There is a second hazard. A statement that had `on_replace` executed for it is not inscribed in stone.
It can still be undone before it commits: a later trigger rejects it, or a rollback to a savepoint removes it. Tarantool does not tell `on_replace` about these events. Thus a plugin that
records values in `on_replace` can act on a change that was not actually committed.

**Solution.**

- `txn_id()` gives a unique id of the current transaction (`box_txn_id`).
  Nested DML is in the same transaction, so it has the same id.
- The commit and rollback triggers can iterate over the effectively
  applied statements of the transaction (see R8). The plugin reads the facts at commit, not in
  `on_replace`. An undone statement is not in the list.
- Two helpers in `picodata-plugin` cover the usual cases (see "Helpers"):
  - a **space commit trigger**: one call for each committed transaction,
    with the statements of that space (unrelated statements are filtered out);
  - **`TxnFold<T>`**: folds the statements of a transaction into one value
    of type `T`. Each `on_replace` call adds its data to the value of the
    current transaction (for example, the keys it changed). When the
    transaction ends, `on_end` gets the value one time, with the outcome:
    commit or rollback. Thus the plugin acts once for each transaction (one
    cache invalidation, one event, one worker wake-up), not once for each
    statement. `TxnFold` adds the commit hook and removes the value on every
    path, so the plugin does not keep its own map of open transactions.

### 4. Trigger rejecting a write must not break Raft replication

A trigger runs for every write to the space: local writes, Raft apply
and replication. If a trigger rejects a write during Raft apply, the apply is
retried for ever. On a replica, the replication applier stops.
Restricting the scope to only allow user spaces does not help: global tables also go through Raft apply.

**Solution.** Do not allow rejecting writes in phase 1 at all: make `on_replace` callback return `()`.

Phase 2 can restrict rejections to only apply to local writes, for which it needs R10 (to know which writes _are_ local writes).

The callback return type can be extended to allow `Result<(), BoxError>` with no breaking change by using a sealed trait.

### 5. Space triggers installed on picodata global tables get executed twice on the Raft leader

The Raft leader first runs a change in a CaS trial transaction and rolls
it back. Then each instance, including the Raft leader, applies the committed Raft entry.
Without special care, space trigger will run for both changes.

**Solution.** In phase 1, don't fix the problem/pitfall itself, but provide an ergonomic way to act on changes in `on_commit` trigger. Since the trial transaction is later rolled back, `on_commit` will run only once for a specific set of changes.

In phase 2 change origin tracking (R10) will be implemented, so, if needed, `on_replace` calls can be skipped during CaS trial transaction.

### 6. Writes from inside a trigger

Some plugins write to other spaces from a trigger (R5). Tarantool allows
this.
The write is in the same transaction and fires the triggers of those
spaces, up to a depth of 3. 
If the callback modifies the space it's installed on, the same callback will be ran reentrantly.

**Solution.**

- Callbacks are accepted as `Fn` closures. `FnMut` cannot be used for reentrant callbacks, since this would require having two `&mut` to the same state. If a callback needs mutable state, it should use iterior mutability (e.g. `Cell` or `RefCell`).
- The rustdoc documents rules for allowed DML: do not hold a `RefCell`
  borrow across the write, do not run DDL, do not mix engines.
- Picodata has extra rules: write only to local spaces and spaces backing sharded tables.
  Writing to spaces backing global tables is not supported (it has to go through picodata CaS).
  When writing to space backing a sharded table, only do so on the master of the replicaset.

### 7. System spaces

Plugins can install triggers on system spaces, for example `_truncate` and `_bucket`.
A trigger that changes or rejects a write to a system space can break the cluster.

**Solution.** Only allow non-modifying triggers on system spaces (`id <= 1024`).
Phase 1 has only infallible `on_replace` and no `on_before_replace`, so this requirement is satisfied trivially.
In phase 2, the safe API refuses to install a fallible `on_replace` and any `before_replace` on a system spaces.
Lua and raw FFI are not changed by this ADR, so they can still break the cluster.

### 8. Plugin unload

The code of a trigger callback, its trampolines and its `destroy` are in the
plugin library. If Picodata unloads the library while Tarantool still has the
trigger in a list, the next call to the trigger or to its `destroy` runs code
that is no longer mapped. This can occur if a plugin leaks a `TriggerGuard`
(for example, it keeps it in a `thread_local!` or calls `mem::forget`), or if
a transaction trigger is still pending when the plugin stops.

**Solution.** Not in this ADR. The plugin life cycle and the unload of plugin
libraries are in a separate ADR, core/picodata!4071. The rule there is that
Picodata never unloads a plugin library after it loads it, thus the code of a
trigger stays valid until the process stops. But a plugin must still drop all
its `TriggerGuard`s in `on_stop()`, so that its triggers do not run after the
plugin stops.

## Public API

The API is in the `tarantool` crate, behind the `picodata` feature. Plugins
access it through `picodata_plugin::system::tarantool` re-export.

```rust
// Space triggers
impl Space {
    pub fn on_replace<F, R>(&self, f: F) -> Result<TriggerGuard, Error>
    where
        F: Fn(&ReplaceEvent) -> R + 'static,
        R: TriggerReturn;
}
#[must_use]
pub struct TriggerGuard { /* !Send */ }
impl ReplaceEvent {
    pub fn space_id(&self) -> SpaceId;
    pub fn old_tuple(&self) -> Option<&Tuple>;
    pub fn new_tuple(&self) -> Option<&Tuple>;
    pub fn txn_id(&self) -> TxnId;
}

// Transaction triggers
pub fn txn_id() -> Option<TxnId>;
pub fn on_commit<F: FnOnce(&TxnEvent) + 'static>(f: F) -> Result<(), TxnTriggerError>;
pub fn on_rollback<F: FnOnce(&TxnEvent) + 'static>(f: F) -> Result<(), TxnTriggerError>;
impl TxnEvent {
    pub fn txn_id(&self) -> TxnId;
    pub fn stmts(&self) -> impl Iterator<Item = TxnStmt> + '_;
}
// TxnStmt: space_id(), old_tuple(), new_tuple(). It owns its tuples.
```

Rules:

- Everything is `!Send`. Triggers can only be used on the TX thread.
- `on_commit` and `on_rollback` return an error if there is no
  current transaction, or if it is already aborted or committing.
  Thus a TX trigger cannot add another TX trigger.
- A commit or rollback trigger must not yield or do DML.
  If it needs to write data, it should signal another fiber to do it on its behalf.
  It can, however, add and remove space triggers.
- `TriggerReturn` is sealed and the errors are `#[non_exhaustive]`, so
  phase 2 adds to them with no breaking change.

### Helpers in `picodata-plugin`

These helpers use only the public API above.

```rust
pub trait SpaceTriggerExt {
    /// Runs `f` once after each committed transaction that changed the
    /// space, with the committed statements of this space.
    fn on_commit<F: Fn(&SpaceCommitEvent) + 'static>(&self, f: F)
        -> Result<TriggerGuard, Error>;
}

impl<T: Default + 'static> TxnFold<T> {
    pub fn new(on_end: fn(TxnOutcome<'_>, T)) -> Self;
    /// The first call in a transaction adds the hook.
    pub fn with_mut<R>(&self, f: impl FnOnce(&mut T) -> R) -> Result<R, TxnFoldError>;
}
pub enum TxnOutcome<'a> { Commit(&'a TxnEvent), Rollback }
```

#### Why `TxnFold`

**The problem.** `on_replace` runs once for each statement. But a plugin
usually wants to act once for each transaction, and only if the transaction
commits: send one event, clear the cache one time, wake a worker one time.
If the plugin adds an `on_commit` hook from `on_replace`, a transaction with
10 statements gets 10 hooks:

```rust
watched.on_replace(|_| {
    let _ = transaction::on_commit(|e| emit_all(e));   // one hook for each statement
})?;
```

To get one hook, the plugin must keep a map of open transactions, keyed by
`TxnId`. It adds the hook on the first statement, adds data to the entry on
each statement, uses the entry at commit, and removes it on every failure
path.

**Why the name.** This is a fold, similar to `Iterator::fold`:

| `Iterator::fold` | `TxnFold` |
|---|---|
| a start value | `T::default()`, made on the first statement |
| a step for each element | `with_mut`, called from `on_replace` for each statement |
| the result | `on_end` gets the value when the transaction ends |

There is one difference: a transaction can roll back. Then `on_end` gets
`TxnOutcome::Rollback`, and the plugin usually discards the value.

**How it works.**

- The first `with_mut` in a transaction makes the value and adds one
  `on_commit` hook.
- Each next `with_mut` in the same transaction gets the same value.
- When the transaction ends, `on_end` gets the value one time:
  `TxnOutcome::Commit` with the event, or `TxnOutcome::Rollback` on every
  other path. The `Drop` of the commit hook covers the other paths, thus
  `TxnFold` needs no `on_rollback` hook.

**Example: one event for each committed transaction, with no state.**

```rust
thread_local! {
    static NOTIFY: TxnFold<()> = TxnFold::new(|outcome, ()| {
        if let TxnOutcome::Commit(event) = outcome {
            for stmt in event.stmts().filter(|s| s.space_id() == WATCHED) {
                emit_event(stmt.old_tuple(), stmt.new_tuple());   // only the statements that remain
            }
        }
    });
}

let guard = watched.on_replace(|_| {
    // The first call in a transaction adds the hook. The next calls do nothing.
    if let Err(e) = NOTIFY.with(|n| n.with_mut(|_| ())) { log::error!("{e}") }
})?;
```

**Example: collect values during the transaction, and use them once at the
end.**

```rust
thread_local! {
    // The keys that the transaction changed, given to `on_end` one time.
    static TOUCHED: TxnFold<Vec<String>> = TxnFold::new(|outcome, keys| match outcome {
        TxnOutcome::Commit(_) => cache_invalidate(&keys),   // one call for all keys
        TxnOutcome::Rollback => {}                          // the keys are dropped
    });
}

let guard = space.on_replace(|e| {
    let key = key_of(e.new_tuple().or(e.old_tuple()).unwrap());
    if let Err(e) = TOUCHED.with(|t| t.with_mut(|keys| keys.push(key))) { log::error!("{e}") }
})?;
```

A statement that is undone after its `on_replace` (a rollback to a
savepoint) still adds its key in the second example. The result is one more
cache invalidation, which is safe. If the plugin needs exact facts, it reads
`event.stmts()` at commit, as in the first example.

#### Space commit trigger

The space commit trigger is implemented as an `on_replace` trigger using `TxnFold`: the first
statement of a transaction adds one commit trigger.
The commit trigger then executes the user-supplied callback, filtering statements to only those touching the monitored space.

## Usage scenarios

The API must make these plugin cases simple and correct. Each one is a
test in the deliverables.

| Scenario | What the API must give |
|---|---|
| Clear a cache on each instance after a committed change | A space commit trigger runs on every instance (local write, Raft apply, replication) and never for a rollback or the CaS trial. |
| Keep an in-memory view of a system table | A space commit trigger on a system space, with the old and the new tuple of each committed statement. |
| Collect the changes of a transaction and give them to a fiber | `TxnFold` or `on_commit`. The statements outlive the hook, so a fiber can use them. |
| Clean related data when a row is deleted | Nested DML from `on_replace`, on the master only. |
| Add and remove triggers when a registry row changes | Add and drop guards from a commit hook, for committed rows only. |
| Add a trigger again when its table is dropped and created again | A commit trigger on `_pico_table` finds the new space and adds the trigger again. |

## Changes in Tarantool

Two new exports:

- **`box_trigger_new(run, destroy, data)` and `box_trigger_delete(t)`.**
  Tarantool allocates an opaque trigger that calls `run(data, event)` and
  `destroy(data)`. A plugin binary depends only on the function
  signatures, not on the layout of `struct trigger`. The already-existing
  `box_trigger_add` and `box_trigger_clear` accept the opaque trigger pointer.
- **`box_txn_current_active()`.** Gives the current transaction if it still
  can take statements and triggers, otherwise - NULL. Rust needs it to install a
  transaction trigger outside a space trigger (R6), and to refuse a install a trigger on a
  transaction that is already aborted or committing.

## Additional notes

- Plugins remove their Lua and FFI glue, and its bugs.
- No Lua in the hot path.
- A plugin cannot break raft replication with a rejecting trigger in phase 1.
- A plugin that needs the API needs a Picodata version with the new
  exports. The SDK version check of plugins covers this.
- Phase 1 has no way to skip the CaS trial in `on_replace` trigger. Plugins should prefer using
  the space commit trigger instead.
- We decided not to add a handle to uninstall a transaction trigger. No plugin
  needs it. A separate function can add it later with no breaking change.

## Deferred until later

Each item gets its own design. Phase 1 does not block them.

1. **Origin of a change tracking (R10).** The CaS trial and Raft apply are Picodata concepts, so this API needs to go into `picodata-plugin`.
2. **`on_replace` rejecting a write (R11).** Only possible to reject a local write on a user space.
3. **`before_replace` (R12).** Needs a new export `box_txn_set_new_tuple`,
   a solution to dealing with CaS trial transaction, and a way to ensure that a changed tuple on a global table is the same on all instances.
4. **`on_wal_write` triggers.** Tarantool has a third list of transaction
   triggers, which runs after the WAL write and before `on_commit`. Lua
   does not expose it, and no plugin needs it now. A separate function
   can add it later with no breaking change.

## Deliverables

| Item | Where |
|---|---|
| `box_trigger_new`, `box_trigger_delete`, `box_txn_current_active` | core/tarantool |
| Space triggers, transaction triggers, `txn_id`, statement iterator | `tarantool` crate, feature `picodata` |
| Space commit trigger, `TxnFold` | `picodata-plugin` |
| Rules for plugin authors (rustdoc) | `tarantool` crate and `picodata-plugin` |
| A test for each usage scenario | Picodata integration tests |

## Links

- Superseded: core/picodata!2445, core/picodata!3913, core/picodata!2465,
  core/tarantool!551
- Related: core/picodata!4071 (plugin life cycle and unload)
