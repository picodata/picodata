use crate::catalog_cache::CatalogCache;
use crate::column_name;
use crate::schema::IndexDef;
use crate::schema::IndexOption;
use crate::schema::INITIAL_SCHEMA_VERSION;
use crate::storage::index_by_ids_unchecked;
use crate::storage::space_by_id_unchecked;
use crate::storage::SystemTable;
use crate::storage::ToEntryIter;
use crate::storage::MP_CUSTOM;
use smol_str::SmolStr;
use tarantool::index::FieldType as IndexFieldType;
use tarantool::index::Index;
use tarantool::index::IndexIteratorV2;
use tarantool::index::IndexType;
use tarantool::index::IteratorType;
use tarantool::index::Part;
use tarantool::msgpack;
use tarantool::session::UserId;
use tarantool::space::Field;
use tarantool::space::FieldType;
use tarantool::space::Space;
use tarantool::space::SpaceId;
use tarantool::space::SpaceType;
use tarantool::space::SystemSpace;
use tarantool::space::TypedArray;
use tarantool::space::UpdateOps;

////////////////////////////////////////////////////////////////////////////////
// ViewDef
////////////////////////////////////////////////////////////////////////////////

/// Identifier of a view. Views have no space, so the identifiers are
/// independent of the space identifiers.
pub type ViewId = u32;

/// Definition of a view from the `_pico_view` system table.
///
/// A view is a named query. The query is inlined into every statement that
/// references the view, so the view has no space and no data of its own.
#[derive(Clone, Debug, msgpack::Encode, msgpack::Decode, PartialEq, Eq)]
pub struct ViewDef {
    pub id: ViewId,
    pub name: SmolStr,
    /// The columns of the view with their types, as they were when the view
    /// was created. The entry is the same as the `format` of a table in
    /// `_pico_table`, so the information views can read both the same way.
    ///
    /// A name is the name that `CREATE VIEW` gives to the column where the
    /// statement names it, and the name of the query column otherwise. On
    /// every use of the view, the planner gives these names to the output
    /// columns of the query of the view by position, see `build_view_plan`.
    /// The positions hold: the query lists its columns (CREATE VIEW rejects
    /// `*`), so a column added to a table does not reach the view, and the
    /// columns of a table or a view behind it are read by name.
    ///
    /// The types are for display: the query is planned anew on every use, so
    /// the types of the view are always those of the query.
    pub format: Vec<Field>,
    /// The text of the query that defines the view.
    pub query: SmolStr,
    /// `false` while the view is being created or dropped.
    pub operable: bool,
    pub schema_version: u64,
    pub owner: UserId,
}

impl ViewDef {
    /// Index (0-based) of field "operable" in the `_pico_view` table format.
    pub const FIELD_OPERABLE: usize = 4;
    /// Index (0-based) of field "schema_version" in the `_pico_view` table format.
    pub const FIELD_SCHEMA_VERSION: usize = 5;

    /// Format of the `_pico_view` global table.
    #[inline(always)]
    pub fn format() -> Vec<Field> {
        vec![
            Field::from(("id", FieldType::Unsigned)).is_nullable(false),
            Field::from(("name", FieldType::String)).is_nullable(false),
            // The entries are msgpack maps, as in the `format` of `_pico_table`.
            Field::from(("format", FieldType::Array(TypedArray::Any))).is_nullable(false),
            Field::from(("query", FieldType::String)).is_nullable(false),
            Field::from(("operable", FieldType::Boolean)).is_nullable(false),
            Field::from(("schema_version", FieldType::Unsigned)).is_nullable(false),
            Field::from(("owner", FieldType::Unsigned)).is_nullable(false),
        ]
    }

    /// A dummy instance of the type for use in tests.
    #[inline(always)]
    pub fn for_tests() -> Self {
        Self {
            id: 3,
            name: "v".into(),
            format: vec![
                Field::from(("a", FieldType::Integer)).is_nullable(true),
                Field::from(("b", FieldType::String)).is_nullable(true),
            ],
            query: "SELECT x, y FROM t".into(),
            operable: true,
            schema_version: 421,
            owner: 42,
        }
    }
}

////////////////////////////////////////////////////////////////////////////////
// PicoView
////////////////////////////////////////////////////////////////////////////////

/// A struct for accessing the `_pico_view` system table contents.
#[derive(Debug, Clone)]
pub struct PicoView {
    pub space: Space,
    pub index_id: Index,
    pub index_name: Index,
}

impl SystemTable for PicoView {
    const TABLE_NAME: &'static str = "_pico_view";
    const TABLE_ID: SpaceId = 536;

    fn format() -> Vec<Field> {
        ViewDef::format()
    }

    fn index_definitions() -> Vec<IndexDef> {
        vec![
            IndexDef {
                table_id: Self::TABLE_ID,
                // Primary index
                id: 0,
                name: "_pico_view_pkey".into(),
                ty: IndexType::Tree,
                opts: vec![IndexOption::Unique(true)],
                parts: vec![Part::from(("id", IndexFieldType::Unsigned)).is_nullable(false)],
                operable: true,
                // This means the local schema is already up to date and main loop doesn't need to do anything
                schema_version: INITIAL_SCHEMA_VERSION,
            },
            IndexDef {
                table_id: Self::TABLE_ID,
                id: 1,
                name: "_pico_view_name".into(),
                ty: IndexType::Tree,
                opts: vec![IndexOption::Unique(true)],
                parts: vec![Part::from(("name", IndexFieldType::String)).is_nullable(false)],
                operable: true,
                // This means the local schema is already up to date and main loop doesn't need to do anything
                schema_version: INITIAL_SCHEMA_VERSION,
            },
        ]
    }
}

impl PicoView {
    /// The statements that create the table in a cluster that was
    /// bootstrapped before the table existed. They must produce the same
    /// definition as [`SystemTable::format`] and
    /// [`SystemTable::index_definitions`].
    pub const SQL_CREATE: &'static str = "
        CREATE TABLE _pico_view (
            id              UNSIGNED  NOT NULL,
            name            TEXT      NOT NULL,
            format          ANY[]     NOT NULL,
            query           TEXT      NOT NULL,
            operable        BOOLEAN   NOT NULL,
            schema_version  UNSIGNED  NOT NULL,
            owner           UNSIGNED  NOT NULL,

            PRIMARY KEY (id)
        )
        DISTRIBUTED GLOBALLY
    ";
    /// `CREATE TABLE` names the primary index after the id of the table.
    pub const SQL_RENAME_PRIMARY_INDEX: &'static str =
        "ALTER INDEX \"536_pkey\" RENAME TO _pico_view_pkey";
    pub const SQL_CREATE_NAME_INDEX: &'static str =
        "CREATE UNIQUE INDEX _pico_view_name ON _pico_view (name)";

    pub const fn new() -> Self {
        Self {
            space: space_by_id_unchecked(Self::TABLE_ID),
            index_id: index_by_ids_unchecked(Self::TABLE_ID, 0),
            index_name: index_by_ids_unchecked(Self::TABLE_ID, 1),
        }
    }

    pub fn create(&self) -> tarantool::Result<()> {
        let (space, indexes) =
            Self::create_space(Self::TABLE_NAME, Some(Self::TABLE_ID), SpaceType::DataLocal)?;

        debug_assert_eq!(self.space.id(), space.id());
        debug_assert_eq!(self.index_id.id(), indexes[0].id());
        debug_assert_eq!(self.index_name.id(), indexes[1].id());

        Ok(())
    }

    /// Whether this instance has the table to read. An instance bootstrapped
    /// before views appeared has no `_pico_view` until the catalog upgrade
    /// creates it, and so has no views. The upgrade itself runs `CREATE TABLE
    /// _pico_view`, which looks for a view with this name.
    ///
    /// This says nothing about the cluster: an instance which joined before
    /// the upgrade has the table, unlike the instances upgraded in place. The
    /// cluster has the table if `_pico_table` has it.
    #[inline]
    pub fn is_created(&self) -> tarantool::Result<bool> {
        Ok(Space::from(SystemSpace::Space)
            .get(&[Self::TABLE_ID])?
            .is_some())
    }

    #[inline]
    pub fn by_id(&self, id: ViewId) -> tarantool::Result<Option<ViewDef>> {
        if !self.is_created()? {
            return Ok(None);
        }
        let Some(tuple) = self.space.get(&[id])? else {
            return Ok(None);
        };
        Ok(Some(tarantool::msgpack::decode(tuple.data())?))
    }

    /// The catalog upgrade creates the name index in the step after the
    /// table. Between the two steps this fails with a "no index" error,
    /// and with it every DDL statement that checks a name against the
    /// views. We accept this: the window is open only while the upgrade
    /// stays between its steps, and the next step closes it.
    #[inline]
    pub fn by_name(&self, name: &str) -> tarantool::Result<Option<ViewDef>> {
        if !self.is_created()? {
            return Ok(None);
        }
        let Some(tuple) = self.index_name.get(&[name])? else {
            return Ok(None);
        };
        Ok(Some(tarantool::msgpack::decode(tuple.data())?))
    }

    /// The identifier for a new view: one more than the largest identifier
    /// in use, or 1 when there are no views.
    #[inline]
    pub fn next_id(&self) -> tarantool::Result<ViewId> {
        let mut iter = self.index_id.select_v2(IteratorType::LE, &[ViewId::MAX])?;
        let Some(tuple) = iter.next() else {
            return Ok(1);
        };
        let max_id: ViewId = tuple?.field(0)?.expect("view id should always be present");
        Ok(max_id + 1)
    }

    // The write methods pass the stored row to the catalog cache, see
    // `crate::catalog_cache`.

    #[inline]
    pub fn put(&self, view: &ViewDef, cache: &CatalogCache) -> tarantool::Result<()> {
        let tuple = self.space.replace(tarantool::tuple::RawBytes::new(
            &tarantool::msgpack::encode(view),
        ))?;
        cache.put_view(&tuple);
        Ok(())
    }

    #[inline]
    pub fn delete(&self, id: ViewId, cache: &CatalogCache) -> tarantool::Result<()> {
        self.space.delete(&[id])?;
        cache.remove_view(id);
        Ok(())
    }

    #[inline]
    pub fn update_operable(
        &self,
        id: ViewId,
        operable: bool,
        cache: &CatalogCache,
    ) -> tarantool::Result<()> {
        let mut ops = UpdateOps::with_capacity(1);
        ops.assign(column_name!(ViewDef, operable), operable)?;
        if let Some(tuple) = self.space.update(&[id], ops)? {
            cache.put_view(&tuple);
        }
        Ok(())
    }
}

impl Default for PicoView {
    fn default() -> Self {
        Self::new()
    }
}

impl ToEntryIter<MP_CUSTOM> for PicoView {
    type Entry = ViewDef;

    #[inline(always)]
    fn index_iter(&self) -> tarantool::Result<IndexIteratorV2> {
        self.space.select_v2(IteratorType::All, &())
    }
}

/// The tests run inside the `picodata test` harness, like the other
/// tests that need a tarantool instance (see `test/inner.rs`).
mod tests {
    use super::*;
    use crate::sql::router::RouterMetadata;
    use crate::storage::Catalog;
    use sql::errors::SbroadError;
    use sql::executor::engine::Metadata;
    use sql::frontend;
    use sql::ir::function::Function;
    use sql::ir::node::ddl::Ddl;
    use sql::ir::node::{CreateIndex, CreateTable, RenameIndex};
    use sql::ir::relation::{Column, ColumnRole, Table};
    use sql::ir::types::{DerivedType, UnrestrictedType};
    use std::time::Duration;
    use tarantool::space::FieldType;

    /// `RouterMetadata` reads the tables from the catalog cache of the raft
    /// node, which the test does not have. This metadata gets `_pico_view`
    /// from the definition of the bootstrap.
    struct BootstrapMetadata(RouterMetadata);

    impl Metadata for BootstrapMetadata {
        fn table(&self, table_name: &str) -> Result<Table, SbroadError> {
            assert_eq!(table_name, PicoView::TABLE_NAME);
            let columns = PicoView::format()
                .into_iter()
                .map(|field| Column {
                    name: field.name.into(),
                    r#type: DerivedType::new(UnrestrictedType::try_from(field.field_type).unwrap()),
                    role: ColumnRole::User,
                    is_nullable: field.is_nullable,
                })
                .collect();
            Table::new_system(PicoView::TABLE_ID, table_name, columns, &["id"])
        }

        fn get_index_id(&self, index_name: &str, table_name: &str) -> Result<u32, SbroadError> {
            self.0.get_index_id(index_name, table_name)
        }

        fn function(&self, fn_name: &str) -> Result<&Function, SbroadError> {
            self.0.function(fn_name)
        }

        fn waiting_timeout(&self) -> Duration {
            self.0.waiting_timeout()
        }

        fn sharding_column(&self) -> &str {
            self.0.sharding_column()
        }

        fn sharding_key_by_space(&self, space: &str) -> Result<Vec<SmolStr>, SbroadError> {
            self.table(space)?.get_sharding_column_names()
        }

        fn sharding_positions_by_space(&self, space: &str) -> Result<Vec<usize>, SbroadError> {
            Ok(self.table(space)?.get_sk()?.to_vec())
        }
    }

    /// The SQL that creates the table on upgrade must define the same
    /// table as the bootstrap of a new cluster.
    #[::tarantool::test]
    fn sql_create_matches_the_definition() {
        let _storage = Catalog::for_tests();
        let metadata = BootstrapMetadata(RouterMetadata::new());

        let plan =
            frontend::sql::transform_into_plan(PicoView::SQL_CREATE, &[], &metadata).unwrap();
        let Ddl::CreateTable(CreateTable {
            name,
            format,
            primary_key,
            sharding_key,
            ..
        }) = plan.get_ddl_node(plan.get_top().unwrap()).unwrap()
        else {
            panic!("expected CREATE TABLE");
        };
        assert_eq!(name, PicoView::TABLE_NAME);
        assert!(sharding_key.is_none(), "the table must be global");

        let expected: Vec<(String, FieldType, bool)> = PicoView::format()
            .into_iter()
            .map(|f| (f.name, f.field_type, f.is_nullable))
            .collect();
        let actual: Vec<(String, FieldType, bool)> = format
            .iter()
            .map(|f| {
                (
                    f.name.to_string(),
                    FieldType::from(&f.data_type),
                    f.is_nullable,
                )
            })
            .collect();
        assert_eq!(actual, expected);

        let [pkey, name_index] = PicoView::index_definitions().try_into().unwrap();
        let pk_fields: Vec<String> = primary_key.iter().map(|(f, _)| f.to_string()).collect();
        let expected_pk: Vec<String> = pkey.parts.iter().map(|p| p.field.to_string()).collect();
        assert_eq!(pk_fields, expected_pk);

        let plan =
            frontend::sql::transform_into_plan(PicoView::SQL_RENAME_PRIMARY_INDEX, &[], &metadata)
                .unwrap();
        let Ddl::RenameIndex(RenameIndex {
            old_name, new_name, ..
        }) = plan.get_ddl_node(plan.get_top().unwrap()).unwrap()
        else {
            panic!("expected ALTER INDEX");
        };
        assert_eq!(old_name.as_str(), format!("{}_pkey", PicoView::TABLE_ID));
        assert_eq!(new_name, &pkey.name);

        let plan =
            frontend::sql::transform_into_plan(PicoView::SQL_CREATE_NAME_INDEX, &[], &metadata)
                .unwrap();
        let Ddl::CreateIndex(CreateIndex {
            name,
            table_name,
            columns,
            unique,
            ..
        }) = plan.get_ddl_node(plan.get_top().unwrap()).unwrap()
        else {
            panic!("expected CREATE INDEX");
        };
        assert_eq!(name, &name_index.name);
        assert_eq!(table_name, PicoView::TABLE_NAME);
        assert!(*unique);
        let expected_parts: Vec<String> = name_index
            .parts
            .iter()
            .map(|p| p.field.to_string())
            .collect();
        let actual_parts: Vec<String> = columns.iter().map(|(c, _)| c.to_string()).collect();
        assert_eq!(actual_parts, expected_parts);
    }
}
