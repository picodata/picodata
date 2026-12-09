use crate::column_name;
use crate::governor::upgrade_operations::versions_for_upgrade;
use crate::schema::{IndexDef, IndexOption, INITIAL_SCHEMA_VERSION};
use crate::storage::{space_by_id_unchecked, SystemTable};
use tarantool::index::{FieldType as IndexFieldType, IndexType, IteratorType, Part};
use tarantool::space::{Field, FieldType, Space, SpaceId, SpaceType, UpdateOps};
use tarantool::tuple::Encode;

////////////////////////////////////////////////////////////////////////////////
/// Governor operation (definition from `_pico_governor_queue` table).
#[derive(Clone, Debug, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct GovernorOperationDef {
    /// Primary identifier.
    pub id: u64,

    /// ID used to group operations.
    pub batch_id: String,

    /// Operation (SQL statement or custom).
    pub op: String,

    /// Format of the operation.
    pub op_format: GovernorOpFormat,

    /// Current status of the operation.
    pub status: GovernorOpStatus,

    /// Detailed information about current status of the operation.
    /// Contains error message when `status = failed`.
    pub status_description: String,

    /// Type of the operation.
    pub kind: GovernorOpKind,

    /// Description of the operation.
    pub description: String,
}

impl Encode for GovernorOperationDef {}

impl GovernorOperationDef {
    /// Construct new upgrade operation.
    pub fn new_upgrade(version: &str, id: u64, op: &str, op_format: GovernorOpFormat) -> Self {
        Self {
            id,
            batch_id: version.to_string(),
            op: op.to_string(),
            op_format,
            description: format!("upgrade to catalog version {version}"),
            ..Self::default()
        }
    }

    /// Format of the `_pico_governor_queue` global table.
    #[inline(always)]
    pub fn format() -> Vec<::tarantool::space::Field> {
        vec![
            Field::from(("id", FieldType::Unsigned)).is_nullable(false),
            Field::from(("batch_id", FieldType::String)).is_nullable(false),
            Field::from(("op", FieldType::String)).is_nullable(false),
            Field::from(("op_format", FieldType::String)).is_nullable(false),
            Field::from(("status", FieldType::String)).is_nullable(false),
            Field::from(("status_description", FieldType::String)).is_nullable(false),
            Field::from(("kind", FieldType::String)).is_nullable(false),
            Field::from(("description", FieldType::String)).is_nullable(false),
        ]
    }
}

impl std::fmt::Display for GovernorOperationDef {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        write!(
            f,
            "(id: {}, batch_id: {}, op: {}, op_format: {}, status: {}, kind: {}, description: {})",
            self.id,
            self.batch_id,
            self.op,
            self.op_format,
            self.status,
            self.kind,
            self.description
        )
    }
}

::tarantool::define_str_enum! {
    /// Governor operation status.
    #[derive(Default)]
    pub enum GovernorOpStatus {
        /// Operation is pending.
        #[default]
        Pending = "pending",

        /// Operation is completed successfully.
        Done = "done",

        /// Operation is completed with error.
        Failed = "failed",
    }
}

::tarantool::define_str_enum! {
    /// Governor operation type.
    #[derive(Default)]
    pub enum GovernorOpKind {
        /// Upgrade operation.
        #[default]
        Upgrade = "upgrade",

        /// Custom operation.
        Custom = "custom",
    }
}

::tarantool::define_str_enum! {
    /// Format for `op` field from `_pico_governor_queue`.
    #[derive(Default)]
    pub enum GovernorOpFormat {
        /// SQL statement.
        #[default]
        Sql = "sql",

        /// Internal procedure name for creation.
        ProcName = "proc_name",

        /// Internal script name for executing.
        ExecScript = "exec_script",
    }
}

////////////////////////////////////////////////////////////////////////////////
/// Governor operations queue
/// (struct for accessing of `_pico_governor_queue` table).
#[derive(Debug, Clone)]
pub struct GovernorQueue {
    space: Space,
}

impl SystemTable for GovernorQueue {
    const TABLE_NAME: &'static str = "_pico_governor_queue";
    const TABLE_ID: SpaceId = 522;
    const DESCRIPTION: &'static str = "Stores governor operations.";

    fn format() -> Vec<tarantool::space::Field> {
        GovernorOperationDef::format()
    }

    fn index_definitions() -> Vec<IndexDef> {
        vec![IndexDef {
            table_id: Self::TABLE_ID,
            id: 0,
            name: "_pico_governor_queue_pkey".into(),
            ty: IndexType::Tree,
            opts: vec![IndexOption::Unique(true)],
            parts: vec![Part::from(("id", IndexFieldType::Unsigned)).is_nullable(false)],
            operable: true,
            schema_version: INITIAL_SCHEMA_VERSION,
        }]
    }
}

impl GovernorQueue {
    pub const fn new() -> Self {
        Self {
            space: space_by_id_unchecked(Self::TABLE_ID),
        }
    }

    pub fn create(&self) -> tarantool::Result<()> {
        let (space, _indexes) =
            Self::create_space(Self::TABLE_NAME, Some(Self::TABLE_ID), SpaceType::DataLocal)?;

        debug_assert_eq!(self.space.id(), space.id());

        Ok(())
    }

    /// Gets all operations from `_pico_governor_queue` table.
    /// If the table does not exist (because it has not been created yet),
    /// returns an empty vector.
    #[inline]
    pub fn all_operations(&self) -> tarantool::Result<Vec<GovernorOperationDef>> {
        let iter = self.space.select_v2(IteratorType::All, &())?;
        let mut result = vec![];
        for tuple in iter {
            result.push(tuple?.decode()?);
        }
        Ok(result)
    }

    /// Updates operation status.
    #[inline]
    pub fn update_status(&self, id: u64, status: GovernorOpStatus) -> tarantool::Result<()> {
        let mut ops = UpdateOps::with_capacity(1);
        ops.assign(column_name!(GovernorOperationDef, status), status)?;
        self.space.update(&[id], ops)?;
        Ok(())
    }

    /// Gets the next pending governor operation from `_pico_governor_queue`,
    /// the one the governor runs next.
    ///
    /// During a system catalog upgrade from `current_catalog_version` to
    /// `pending_catalog_version` it's the first pending operation of the
    /// catalog versions the upgrade goes through, see [`versions_for_upgrade`].
    /// Otherwise it's the first pending operation which isn't an upgrade one.
    #[inline]
    pub fn next_pending_operation(
        &self,
        current_catalog_version: &str,
        pending_catalog_version: Option<&str>,
    ) -> tarantool::Result<Option<GovernorOperationDef>> {
        let mut iter = self.all_operations()?.into_iter();
        let Some(pending_catalog_version) = pending_catalog_version else {
            let next_op = iter.find(|op| {
                op.kind != GovernorOpKind::Upgrade && op.status == GovernorOpStatus::Pending
            });
            return Ok(next_op);
        };

        let Some(versions) = versions_for_upgrade(current_catalog_version, pending_catalog_version)
        else {
            return Err(tarantool::error::Error::other(format!(
                "cannot upgrade the system catalog from version {current_catalog_version} to version {pending_catalog_version}"
            )));
        };
        let next_op = iter.find(|op| {
            op.kind == GovernorOpKind::Upgrade
                && op.status == GovernorOpStatus::Pending
                && versions.contains(&op.batch_id.as_str())
        });
        Ok(next_op)
    }
}

impl Default for GovernorQueue {
    fn default() -> Self {
        Self::new()
    }
}
