use crate::backend::sql::tree::{OrderedSyntaxNodes, SyntaxPlan};
use crate::errors::{Entity, SbroadError};
use crate::executor::engine::helpers::{
    table_name, write_insert_args, TupleBuilderCommand, TupleBuilderPattern,
};
use crate::executor::engine::VersionMap;
use crate::executor::ir::ExecutionPlan;
use crate::executor::vtable::{VTableTuple, VirtualTable, VirtualTableTupleEncoder};
use crate::ir::helpers::RepeatableState;
use crate::ir::node::NodeId;
use crate::ir::relation::Column;
use crate::ir::tree::Snapshot;
use crate::ir::value::Value;
use rmp::encode::write_array_len;
use smol_str::{format_smolstr, SmolStr};
use sql_protocol::dml::delete::DeleteFilteredPacket;
use sql_protocol::dml::insert::{ConflictPolicy, InsertMaterializedPacket, InsertPacket};
use sql_protocol::dml::update::{UpdateLocalPacket, UpdateSharedKeyPacket, UpdateType};
use sql_protocol::dql_encoder::{
    ColumnType, DQLOptions, DqlCacheMissPacket, DqlPacket, MsgpackEncode,
};
use std::collections::{hash_map, HashMap, HashSet};
use std::io::Write;
use std::iter::Enumerate;
use std::ops::Not;
use std::rc::Rc;
use std::slice;
use tarantool::msgpack::{self, Context, Encode};
use uuid::fmt::Hyphenated;
use uuid::Uuid;

/// Adapter for a slice to satisfy protocol trait MsgpackEncode
pub struct ArrayMsgpackEncoder<'e, V>
where
    V: Encode,
{
    data: &'e [V],
}

impl<'e, V> ArrayMsgpackEncoder<'e, V>
where
    V: Encode,
{
    fn new(data: &'e [V]) -> Self {
        Self { data }
    }
}

impl<V: Encode> MsgpackEncode for ArrayMsgpackEncoder<'_, V> {
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        self.data
            .encode(w, &Context::DEFAULT)
            .map_err(std::io::Error::other)
    }
}

/// Datasource for DQL queries. It owns a copy of the execution plan: a
/// storage can ask for the full plan after a cache miss while the request
/// is in flight.
pub struct DqlProtocol {
    plan_id: u64,
    sender_id: u64,
    vtables: HashMap<SmolStr, Rc<VirtualTable>>,
    sql_top_id: NodeId,
    constant_ids: Vec<NodeId>,
    params: Vec<Value>,
    plan: ExecutionPlan,
}

/// The DQL message of the router.
pub type DqlProtocolPacket<'a> = DqlPacket<
    Versions<'a, u32>,
    Versions<'a, [u32; 2]>,
    VTables<'a>,
    ArrayMsgpackEncoder<'a, Value>,
>;

/// The entries of a schema version map of the plan.
#[derive(Clone)]
pub struct Versions<'a, K>(hash_map::Iter<'a, K, u64>);

impl<K: Copy> Iterator for Versions<'_, K> {
    type Item = (K, u64);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|(key, version)| (*key, *version))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl<K: Copy> ExactSizeIterator for Versions<'_, K> {}

/// The virtual tables of a DQL message with their rows.
#[derive(Clone)]
pub struct VTables<'a>(hash_map::Iter<'a, SmolStr, Rc<VirtualTable>>);

impl<'a> Iterator for VTables<'a> {
    type Item = (&'a str, VTableRows<'a>);

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let (name, table) = self.0.next()?;
        let rows = VTableRows(table.get_tuples().iter().enumerate());
        Some((name.as_str(), rows))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for VTables<'_> {}

/// The rows of a virtual table in a DQL message, numbered by their position.
#[derive(Clone)]
pub struct VTableRows<'a>(Enumerate<slice::Iter<'a, VTableTuple>>);

impl<'a> Iterator for VTableRows<'a> {
    type Item = VirtualTableTupleEncoder<'a>;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        let (pk, tuple) = self.0.next()?;
        Some(VirtualTableTupleEncoder::new(tuple, pk as u64))
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for VTableRows<'_> {}

impl DqlProtocol {
    /// Returns the plan id used by the remote SQL cache.
    pub fn plan_id(&self) -> u64 {
        self.plan_id
    }

    /// Returns virtual tables visible inside this DQL subtree.
    pub fn vtables(&self) -> &HashMap<SmolStr, Rc<VirtualTable>> {
        &self.vtables
    }

    /// Returns effective DQL options encoded into the protocol message.
    pub fn options(&self) -> DQLOptions {
        self.plan
            .get_ir_plan()
            .effective_options
            .to_protocol_options()
    }

    /// Encodes local SQL parameter values as msgpack.
    pub fn encoded_params(&self) -> Vec<u8> {
        msgpack::encode(&self.params)
    }

    /// Returns schema versions of the tables that the statement reads.
    pub fn table_schema_info(&self) -> Versions<'_, u32> {
        Versions(self.plan.get_ir_plan().table_version_map.iter())
    }

    /// Returns schema versions of the indexes that the statement uses.
    pub fn index_schema_info(&self) -> Versions<'_, [u32; 2]> {
        Versions(self.plan.get_ir_plan().index_version_map.iter())
    }

    /// The protocol message for this DQL. It borrows the virtual tables and
    /// the parameters, so the message can be encoded more than one time.
    pub fn packet(&self) -> DqlProtocolPacket<'_> {
        DqlPacket {
            table_schema_info: self.table_schema_info(),
            index_schema_info: self.index_schema_info(),
            plan_id: self.plan_id,
            sender_id: self.sender_id,
            vtables: VTables(self.vtables.iter()),
            options: self.options(),
            params: ArrayMsgpackEncoder::new(&self.params),
        }
    }
}

/// The text form of a request id, as the packets carry it. The dispatch
/// formats it once for all the packets of a statement; a local execution
/// does not format it.
pub struct RequestIdText([u8; Hyphenated::LENGTH]);

impl RequestIdText {
    pub fn new(id: Uuid) -> Self {
        let mut buf = [0; Hyphenated::LENGTH];
        id.hyphenated().encode_lower(&mut buf);
        Self(buf)
    }

    pub fn as_str(&self) -> &str {
        // SAFETY: `encode_lower` writes only ASCII hex digits and hyphens.
        unsafe { std::str::from_utf8_unchecked(&self.0) }
    }
}

pub struct DeleteCoreData {
    pub space_id: u32,
    pub space_version: u64,
}

/// Protocol data for a delete whose target rows come from a DQL data source.
pub struct FilteredDeleteData<'a> {
    core: DeleteCoreData,
    types: Vec<Column>,
    pattern: TupleBuilderPattern,
    dql_data: &'a DqlProtocol,
}

impl<'a> FilteredDeleteData<'a> {
    /// Creates filtered delete protocol data.
    pub fn new(
        core: DeleteCoreData,
        types: Vec<Column>,
        pattern: TupleBuilderPattern,
        dql_data: &'a DqlProtocol,
    ) -> Self {
        Self {
            core,
            types,
            pattern,
            dql_data,
        }
    }

    /// The protocol message for this delete. It borrows the data, so the
    /// message can be encoded more than one time.
    pub fn packet(&self) -> DeleteFilteredProtocolPacket<'_> {
        DeleteFilteredPacket {
            table_id: self.core.space_id,
            table_version: self.core.space_version,
            column_types: ColumnTypes(self.types.iter()),
            builder: ArrayMsgpackEncoder::new(self.pattern.as_slice()),
            dql: self.dql_data.packet(),
        }
    }
}

pub type DeleteFilteredProtocolPacket<'a> = DeleteFilteredPacket<
    ColumnTypes<'a>,
    ArrayMsgpackEncoder<'a, TupleBuilderCommand>,
    DqlProtocolPacket<'a>,
>;

#[derive(Clone)]
pub struct ColumnTypes<'a>(slice::Iter<'a, Column>);

impl Iterator for ColumnTypes<'_> {
    type Item = ColumnType;

    #[inline]
    fn next(&mut self) -> Option<Self::Item> {
        self.0.next().map(|column| column.r#type.into())
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        self.0.size_hint()
    }
}

impl ExactSizeIterator for ColumnTypes<'_> {}

pub struct InsertCoreData {
    pub space_id: u32,
    pub space_version: u64,
    pub conflict_policy: ConflictPolicy,
}

pub struct TupleInsertData {
    core: InsertCoreData,
    pattern: TupleBuilderPattern,
    vtable: Rc<VirtualTable>,
}

impl TupleInsertData {
    pub fn new(
        core: InsertCoreData,
        vtable: Rc<VirtualTable>,
        pattern: TupleBuilderPattern,
    ) -> Self {
        Self {
            core,
            vtable,
            pattern,
        }
    }

    /// The protocol message for this insert. It borrows the data, so the
    /// message can be encoded more than one time.
    pub fn packet(
        &self,
    ) -> InsertPacket<impl ExactSizeIterator<Item = impl MsgpackEncode + '_> + Clone + '_> {
        let iter = self
            .vtable
            .get_bucket_index()
            .iter()
            .flat_map(|(bid, tuples)| {
                tuples.iter().map(|idx| {
                    InsertTupleEncoder::new(
                        self.vtable
                            .get_tuples()
                            .get(*idx)
                            .expect("tuple must be in vtable"),
                        &self.pattern,
                        Some(*bid),
                    )
                })
            });
        InsertPacket {
            table_id: self.core.space_id,
            table_version: self.core.space_version,
            conflict_policy: self.core.conflict_policy,
            tuples: VTableTupleIterator::new(iter, self.vtable.get_tuples().len()),
        }
    }
}

#[derive(Clone)]
struct VTableTupleIterator<I, V>
where
    I: Iterator<Item = V>,
    V: MsgpackEncode,
{
    iter: I,
    index: usize,
    size: usize,
}

impl<I, V> VTableTupleIterator<I, V>
where
    I: Iterator<Item = V>,
    V: MsgpackEncode,
{
    fn new(iter: I, size: usize) -> Self {
        Self {
            iter,
            index: 0,
            size,
        }
    }
}

impl<I, V> Iterator for VTableTupleIterator<I, V>
where
    I: Iterator<Item = V>,
    V: MsgpackEncode,
{
    type Item = V;

    fn next(&mut self) -> Option<Self::Item> {
        let tuple = self.iter.next()?;
        self.index += 1;
        Some(tuple)
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let len = self.size.saturating_sub(self.index);
        (len, Some(len))
    }
}

impl<I, V> ExactSizeIterator for VTableTupleIterator<I, V>
where
    I: Iterator<Item = V>,
    V: MsgpackEncode,
{
}

/// Helper for encoding tuples into msgpack for insert operation
#[derive(Clone)]
struct InsertTupleEncoder<'t> {
    tuple: &'t VTableTuple,
    pattern: &'t TupleBuilderPattern,
    bucket_id: Option<u64>,
}

impl<'t> InsertTupleEncoder<'t> {
    fn new(
        tuple: &'t VTableTuple,
        pattern: &'t TupleBuilderPattern,
        bucket_id: Option<u64>,
    ) -> Self {
        Self {
            tuple,
            pattern,
            bucket_id,
        }
    }
}

impl MsgpackEncode for InsertTupleEncoder<'_> {
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, self.pattern.len() as u32)?;
        write_insert_args(self.tuple, self.pattern, self.bucket_id.as_ref(), w)
            .map_err(|e| std::io::Error::other(format!("failed to build insert args: {e}")))?;

        Ok(())
    }
}

/// Protocol data for an insert that materializes tuples from a DQL source.
pub struct LocalInsertData<'a> {
    core: InsertCoreData,
    types: Vec<Column>,
    pattern: TupleBuilderPattern,
    dql_data: &'a DqlProtocol,
}

impl<'a> LocalInsertData<'a> {
    /// Creates local insert protocol data.
    pub fn new(
        core: InsertCoreData,
        types: Vec<Column>,
        pattern: TupleBuilderPattern,
        dql_data: &'a DqlProtocol,
    ) -> Self {
        Self {
            core,
            types,
            pattern,
            dql_data,
        }
    }

    /// The protocol message for this insert. It borrows the data, so the
    /// message can be encoded more than one time.
    pub fn packet(&self) -> InsertMaterializedProtocolPacket<'_> {
        InsertMaterializedPacket {
            table_id: self.core.space_id,
            table_version: self.core.space_version,
            conflict_policy: self.core.conflict_policy,
            column_types: ColumnTypes(self.types.iter()),
            builder: ArrayMsgpackEncoder::new(self.pattern.as_slice()),
            dql: self.dql_data.packet(),
        }
    }
}

pub type InsertMaterializedProtocolPacket<'a> = InsertMaterializedPacket<
    ColumnTypes<'a>,
    ArrayMsgpackEncoder<'a, TupleBuilderCommand>,
    DqlProtocolPacket<'a>,
>;

pub struct UpdateCoreData {
    pub space_id: u32,
    pub space_version: u64,
    pub update_type: UpdateType,
}

/// SharedUpdateData is used for shared update.
/// Contains the `vtable` with tuples to delete and tuples to update.
/// The `del_index` field tracks which tuples should be deleted.
pub struct SharedUpdateData {
    core: UpdateCoreData,
    pattern: TupleBuilderPattern,
    del_index: HashSet<usize>,
    vtable: Rc<VirtualTable>,
}

impl SharedUpdateData {
    pub fn new(
        core: UpdateCoreData,
        del_tuple_size: usize,
        vtable: Rc<VirtualTable>,
        pattern: TupleBuilderPattern,
    ) -> Self {
        // if a tuple size is del_tuple_size, then it should be deleted
        let del_size = vtable
            .get_tuples()
            .iter()
            .filter(|t| t.len() == del_tuple_size)
            .count();

        let mut del_index = HashSet::with_capacity(del_size);
        vtable
            .get_tuples()
            .iter()
            .enumerate()
            .filter(|(_, tuple)| tuple.len() == del_tuple_size)
            .for_each(|(i, _)| {
                del_index.insert(i);
            });

        Self {
            core,
            del_index,
            vtable,
            pattern,
        }
    }

    /// The protocol message for this update. It borrows the data, so the
    /// message can be encoded more than one time.
    pub fn packet(
        &self,
    ) -> UpdateSharedKeyPacket<
        impl ExactSizeIterator<Item = impl MsgpackEncode + '_> + Clone + '_,
        impl ExactSizeIterator<Item = impl MsgpackEncode + '_> + Clone + '_,
    > {
        let del_tuples = self.del_index.iter().map(|i| {
            let tuple = self.vtable.get_tuples().get(*i).expect("should be present");
            ArrayMsgpackEncoder::new(tuple.as_slice())
        });
        let iter = self
            .vtable
            .get_bucket_index()
            .iter()
            .flat_map(|(bid, tuples)| {
                tuples
                    .iter()
                    .filter(|i| self.del_index.contains(i).not())
                    .map(|i| {
                        UpdateTupleEncoder::new(
                            self.vtable
                                .get_tuples()
                                .get(*i)
                                .expect("tuple must be in vtable"),
                            &self.pattern,
                            *bid,
                        )
                    })
            });

        // we know that the size of tuples is equal to self.vtable.get_tuples().len() - self.del_index.len()
        // so we use adapter to satisfy the ExactSizeIterator trait
        let tuples =
            VTableTupleIterator::new(iter, self.vtable.get_tuples().len() - self.del_index.len());
        UpdateSharedKeyPacket {
            table_id: self.core.space_id,
            table_version: self.core.space_version,
            update_type: self.core.update_type,
            del_tuples,
            tuples,
        }
    }
}

/// Helper for encoding tuples into msgpack for update operation
#[derive(Clone)]
struct UpdateTupleEncoder<'a> {
    tuple: &'a VTableTuple,
    pattern: &'a TupleBuilderPattern,
    bucket_id: u64,
}

impl<'a> UpdateTupleEncoder<'a> {
    fn new(tuple: &'a VTableTuple, pattern: &'a TupleBuilderPattern, bucket_id: u64) -> Self {
        Self {
            tuple,
            pattern,
            bucket_id,
        }
    }
}

impl MsgpackEncode for UpdateTupleEncoder<'_> {
    fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
        write_array_len(w, self.pattern.len() as u32)?;
        crate::executor::engine::helpers::write_shared_update_args(
            self.tuple,
            self.pattern,
            self.bucket_id,
            w,
        )
        .map_err(std::io::Error::other)?;

        Ok(())
    }
}

/// Protocol data for an update that materializes tuples from a DQL source.
pub struct LocalUpdateData<'a> {
    core: UpdateCoreData,
    types: Vec<Column>,
    pattern: TupleBuilderPattern,
    dql_data: &'a DqlProtocol,
}

impl<'a> LocalUpdateData<'a> {
    /// Creates local update protocol data.
    pub fn new(
        core: UpdateCoreData,
        types: Vec<Column>,
        pattern: TupleBuilderPattern,
        dql_data: &'a DqlProtocol,
    ) -> Self {
        // The local update message has no update type, so a shared update
        // sent with it would lose the delete of the old tuples.
        debug_assert_eq!(core.update_type, UpdateType::Local);
        Self {
            core,
            types,
            pattern,
            dql_data,
        }
    }

    /// The protocol message for this update. It borrows the data, so the
    /// message can be encoded more than one time.
    pub fn packet(&self) -> UpdateLocalProtocolPacket<'_> {
        UpdateLocalPacket {
            table_id: self.core.space_id,
            table_version: self.core.space_version,
            column_types: ColumnTypes(self.types.iter()),
            builder: ArrayMsgpackEncoder::new(self.pattern.as_slice()),
            dql: self.dql_data.packet(),
        }
    }
}

pub type UpdateLocalProtocolPacket<'a> = UpdateLocalPacket<
    ColumnTypes<'a>,
    ArrayMsgpackEncoder<'a, TupleBuilderCommand>,
    DqlProtocolPacket<'a>,
>;

/// Schema versions included in a DQL cache-miss response.
#[derive(Default)]
pub struct PlanVersion {
    /// Table version map observed when the SQL was generated.
    pub table_version_map: VersionMap,
    /// Index version map observed when the SQL was generated.
    pub index_version_map: HashMap<[u32; 2], u64, RepeatableState>,
}

/// Data used to populate a DQL cache-miss response.
#[derive(Default)]
pub struct ExecutionCacheMissData {
    /// Schema versions required to validate the cached SQL.
    pub schema_info: PlanVersion,
    /// Metadata for virtual tables referenced by the generated SQL.
    pub vtables_meta: HashMap<SmolStr, VTableMeta>,
    /// Local SQL rendered for the cache miss.
    pub sql: String,
}

/// Columns of a temporary table and its primary key columns, see
/// [`VirtualTable::temp_table_key`].
pub type VTableMeta = (Vec<(SmolStr, ColumnType)>, Vec<usize>);

/// Describes the temporary tables storage has to create for a dispatch.
fn vtables_metadata(vtables: &HashMap<SmolStr, Rc<VirtualTable>>) -> HashMap<SmolStr, VTableMeta> {
    vtables
        .iter()
        .map(|(name, table)| {
            let columns = table
                .get_columns()
                .iter()
                .map(|column| (column.name.clone(), column.r#type.into()));
            (
                name.clone(),
                (columns.collect(), table.temp_table_key().to_vec()),
            )
        })
        .collect()
}

impl TryFrom<&DqlProtocol> for ExecutionCacheMissData {
    type Error = SbroadError;

    fn try_from(value: &DqlProtocol) -> Result<Self, Self::Error> {
        let sql = {
            let plan_id = value.plan_id();
            let sp = SyntaxPlan::new(&value.plan, value.sql_top_id, Snapshot::Oldest)?;
            let on = OrderedSyntaxNodes::try_from(sp)?;
            let a = on.to_syntax_data()?;
            value
                .plan
                .generate_sql(&a, plan_id, table_name, Some(value.constant_ids.as_slice()))?
        };

        let plan = value.plan.get_ir_plan();
        let schema_info = PlanVersion {
            table_version_map: (*plan.table_version_map).clone(),
            index_version_map: (*plan.index_version_map).clone(),
        };
        Ok(Self {
            schema_info,
            vtables_meta: vtables_metadata(&value.vtables),
            sql,
        })
    }
}

impl ExecutionCacheMissData {
    /// The protocol message for this cache-miss response. It borrows the
    /// data, so the message can be encoded more than one time.
    #[allow(clippy::type_complexity)]
    pub fn packet(
        &self,
    ) -> DqlCacheMissPacket<
        '_,
        Versions<'_, u32>,
        Versions<'_, [u32; 2]>,
        impl ExactSizeIterator<
                Item = (
                    &str,
                    impl ExactSizeIterator<Item = (&str, ColumnType)>,
                    &[usize],
                ),
            > + Clone
            + '_,
    > {
        let versions = &self.schema_info;
        DqlCacheMissPacket {
            table_schema_info: Versions(versions.table_version_map.iter()),
            index_schema_info: Versions(versions.index_version_map.iter()),
            vtables_metadata: self
                .vtables_meta
                .iter()
                .map(|(name, (columns, temp_table_key))| {
                    let columns = columns.iter().map(|(column, ty)| (column.as_str(), *ty));
                    (name.as_str(), columns, temp_table_key.as_slice())
                }),
            sql: self.sql.as_str(),
        }
    }
}

fn dql_sql_top_id_for_top(
    exec_plan: &ExecutionPlan,
    top_id: NodeId,
) -> Result<NodeId, SbroadError> {
    let plan = exec_plan.get_ir_plan();
    if plan.get_relation_node(top_id)?.is_dml() {
        let child_id = plan.children(top_id)[0];
        exec_plan
            .effective_motion_subtree_root(child_id)?
            .ok_or_else(|| {
                SbroadError::Invalid(
                    Entity::Motion,
                    Some(format_smolstr!(
                        "motion {child_id:?} has no effective subtree"
                    )),
                )
            })
    } else {
        Ok(top_id)
    }
}

/// Builds DQL protocol data for an effective subtree rooted at `top_id`.
///
/// Only virtual tables visible from the selected subtree are included.
///
/// # Errors
/// - If the plan id is not set.
/// - If the selected subtree cannot be inspected or parameterized.
pub fn build_dql_protocol_for_top(
    exec_plan: ExecutionPlan,
    top_id: NodeId,
    sender_id: u64,
) -> Result<DqlProtocol, SbroadError> {
    let plan_id = exec_plan.get_plan_id()?;
    let sql_top_id = dql_sql_top_id_for_top(&exec_plan, top_id)?;
    let sql_params = exec_plan.local_sql_params(sql_top_id, Snapshot::Oldest)?;
    let vtables = exec_plan.subtree_vtables(sql_top_id, plan_id)?;
    let (constant_ids, params) = sql_params.into_parts();

    Ok(DqlProtocol {
        plan_id,
        sender_id,
        vtables,
        sql_top_id,
        constant_ids,
        params,
        plan: exec_plan,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ir::node::{Node136, NodeId};
    use crate::test_helpers::{sql_to_optimized_ir, vcolumn_integer_user_non_null};
    use pretty_assertions::assert_eq;

    #[test]
    fn cache_miss_metadata_matches_the_shipped_vtables() {
        let plan = sql_to_optimized_ir(
            r#"SELECT * FROM "test_space"
            WHERE "id" in (SELECT "identification_number" FROM "hash_testing" WHERE "sys_op" < 3)
                OR "id" in (SELECT "identification_number" FROM "hash_testing" WHERE "sys_op" > 5)"#,
            vec![],
        );
        let motions: Vec<NodeId> = plan
            .nodes
            .iter136()
            .enumerate()
            .filter_map(|(offset, node)| {
                matches!(node, Node136::Motion(_)).then_some(NodeId::new136(
                    u32::try_from(offset).expect("node offset must fit into u32"),
                ))
            })
            .collect();
        assert_eq!(2, motions.len(), "expected exactly two motions");

        let mut exec_plan = ExecutionPlan::new(plan);
        for motion_id in &motions {
            let mut vtable = VirtualTable::new();
            vtable.add_column(vcolumn_integer_user_non_null());
            exec_plan
                .get_mut_vtables()
                .insert(*motion_id, Rc::new(vtable));
        }

        // Dispatching one motion subtree.
        let subtree_top = exec_plan
            .get_ir_plan()
            .get_motion_subtree_root(motions[0])
            .unwrap();
        exec_plan.set_plan_id(subtree_top).unwrap();
        let dql = build_dql_protocol_for_top(exec_plan, subtree_top, 42).unwrap();
        assert!(dql.vtables().is_empty());

        let miss = ExecutionCacheMissData::try_from(&dql).unwrap();
        assert_eq!(
            dql.vtables().keys().collect::<HashSet<_>>(),
            miss.vtables_meta.keys().collect::<HashSet<_>>()
        );
    }
}
