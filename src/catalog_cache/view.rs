use super::first_diff;
use crate::catalog::pico_view::{PicoView, ViewDef, ViewId};
use crate::storage::{Catalog, SystemTable as _, ToEntryIter as _};
use ahash::AHashMap;
use smol_str::SmolStr;
use tarantool::tuple::Tuple;

////////////////////////////////////////////////////////////////////////////////
// ViewCache
////////////////////////////////////////////////////////////////////////////////

#[derive(Default)]
pub struct ViewCache {
    by_id: AHashMap<ViewId, ViewDef>,
    by_name: AHashMap<SmolStr, ViewId>,
}

impl ViewCache {
    /// Replaces the definition with id `id`. A name is removed only if it
    /// still points to this key, so changes may be applied in any order.
    pub(crate) fn set(&mut self, id: ViewId, def: Option<ViewDef>) {
        if let Some(old) = self.by_id.remove(&id) {
            if self.by_name.get(&old.name) == Some(&id) {
                self.by_name.remove(&old.name);
            }
        }
        if let Some(def) = def {
            self.by_name.insert(def.name.clone(), id);
            self.by_id.insert(id, def);
        }
    }

    /// A row of `_pico_view` returned by tarantool after a write.
    pub(crate) fn put(&mut self, tuple: &Tuple) {
        let def = decode_view(tuple);
        self.set(def.id, Some(def));
    }

    #[inline]
    pub fn get(&self, id: ViewId) -> Option<&ViewDef> {
        self.by_id.get(&id)
    }

    #[inline]
    pub fn get_by_name(&self, name: &str) -> Option<&ViewDef> {
        let id = self.by_name.get(name)?;
        self.by_id.get(id)
    }

    /// Reads `_pico_view` of `storage` in full. An instance of an older catalog
    /// has no such table, and so no views.
    pub(crate) fn load(storage: &Catalog) -> tarantool::Result<Self> {
        let mut views = Self::default();
        if storage.pico_view.is_created()? {
            for tuple in storage.pico_view.index_iter()? {
                views.put(&tuple?);
            }
        }
        Ok(views)
    }

    /// Compares the cache with `actual`, the definitions freshly loaded from
    /// `_pico_view`, for `CatalogCache::find_mismatch`. Used to ensure that
    /// cache is consistent with storage.
    pub(crate) fn diff(&self, actual: &Self) -> Option<String> {
        let table = PicoView::TABLE_NAME;
        first_diff(table, &self.by_id, &actual.by_id)
            .or_else(|| first_diff(table, &self.by_name, &actual.by_name))
    }
}

////////////////////////////////////////////////////////////////////////////////
// decoding
////////////////////////////////////////////////////////////////////////////////

fn decode_view(tuple: &Tuple) -> ViewDef {
    tarantool::msgpack::decode(tuple.data()).unwrap_or_else(|e| {
        panic!(
            "failed to decode {} row {tuple:?}: {e}",
            PicoView::TABLE_NAME
        )
    })
}

/// Turns a DML into `_pico_view` into a change of the cache. `old` is the row
/// before the DML, `new` is the row tarantool returned from storage `replace`.
///
/// Returns the view id with its new definition, which is `None` if the row was
/// deleted. Returns `None` if the DML changed nothing, e.g. an update of a
/// missing key or an insert skipped on conflict.
pub(crate) fn view_change(
    old: Option<&Tuple>,
    new: Option<&Tuple>,
) -> Option<(ViewId, Option<ViewDef>)> {
    match (new, old) {
        (Some(new), _) => {
            let def = decode_view(new);
            Some((def.id, Some(def)))
        }
        (None, Some(old)) => Some((decode_view(old).id, None)),
        (None, None) => None,
    }
}

////////////////////////////////////////////////////////////////////////////////
// tests
////////////////////////////////////////////////////////////////////////////////

mod tests {
    use super::*;

    fn view(id: ViewId, name: &str, schema_version: u64) -> ViewDef {
        ViewDef {
            id,
            name: name.into(),
            schema_version,
            ..ViewDef::for_tests()
        }
    }

    #[::tarantool::test]
    fn view_recreated_with_another_id() {
        let mut views = ViewCache::default();
        views.set(1, Some(view(1, "v", 1)));

        // The new row may come before the deletion of the old one.
        views.set(2, Some(view(2, "v", 2)));
        views.set(1, None);

        assert_eq!(views.get(1), None);
        assert_eq!(views.get(2), Some(&view(2, "v", 2)));
        assert_eq!(views.get_by_name("v"), Some(&view(2, "v", 2)));

        views.set(2, None);
        assert_eq!(views.get_by_name("v"), None);
    }

    #[::tarantool::test]
    fn diff_views_find_mismatch() {
        let empty = ViewCache::default();
        let mut cached = ViewCache::default();
        assert_eq!(cached.diff(&empty), None);

        cached.set(7, Some(view(7, "v", 1)));
        let msg = cached.diff(&empty).unwrap();
        assert!(msg.contains("_pico_view at key 7"), "{msg}");
    }
}
