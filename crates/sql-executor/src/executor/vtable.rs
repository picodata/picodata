use crate::errors::{Entity, SbroadError};
use crate::executor::engine::helpers::{TupleBuilderCommand, TupleBuilderPattern};
use crate::executor::engine::KeyBuf;
use crate::executor::engine::Sharding;
use crate::executor::result::metadata_type_name;
use crate::ir::helpers::RepeatableState;
use crate::ir::node::NodeId;
use crate::ir::relation::{Column, ColumnRole};
use crate::ir::transformation::redistribution::{ColumnPosition, MotionKey, Target};
use crate::ir::types::DerivedType;
use crate::ir::value::{EncodedValue, Value};
use ahash::AHashSet;
use rmp::encode::{write_array_len, write_map_len, write_str, write_uint};
use rustc_hash::FxHashMap;
use smol_str::{format_smolstr, SmolStr};
use sql_protocol::dql_encoder::MsgpackEncode;
use std::cmp::Ordering;
use std::collections::{hash_map::Entry, HashMap};
use std::fmt::{Display, Formatter};
use std::io::{Error as IoError, Result as IoResult, Write};
use std::rc::Rc;
use std::vec;

use super::Port;

use tarantool::msgpack;
use tarantool::msgpack::Encode;

pub type VTableTuple = Vec<Value>;

/// Row order for [`VirtualTable::remove_duplicates`]: `Value`'s own order,
/// except that two json values compare the way SQL compares them on storage.
///
/// FIXME: `Json` derives `Eq`/`Ord`/`Hash` from its bytes, so `42` and `42.0`
/// differ there. Once those follow SQL equality (which needs a hash that
/// agrees with storage's comparator), drop this and sort by `Value`'s order.
fn dedup_cmp(a: &VTableTuple, b: &VTableTuple) -> Ordering {
    for (left, right) in a.iter().zip(b) {
        let ordering = match (left, right) {
            (Value::Json(l), Value::Json(r)) => l.value_cmp(r),
            _ => left.cmp(right),
        };
        if ordering.is_ne() {
            return ordering;
        }
    }
    a.len().cmp(&b.len())
}

/// Helper struct to group tuples by buckets.
/// key:   bucket id.
/// value: list of positions in the `tuples` list (see `VirtualTable`) corresponding to the bucket.
#[derive(Clone, Debug, PartialEq, Eq)]
struct VTableIndex {
    value: HashMap<u64, Vec<usize>, RepeatableState>,
}

impl VTableIndex {
    fn new() -> Self {
        Self {
            value: HashMap::with_hasher(RepeatableState),
        }
    }

    fn add_entry(&mut self, bucket_id: u64, position: usize) {
        match self.value.entry(bucket_id) {
            Entry::Vacant(entry) => {
                entry.insert(vec![position]);
            }
            Entry::Occupied(entry) => {
                entry.into_mut().push(position);
            }
        }
    }
}

impl From<HashMap<u64, Vec<usize>, RepeatableState>> for VTableIndex {
    fn from(value: HashMap<u64, Vec<usize>, RepeatableState>) -> Self {
        Self { value }
    }
}

/// Result tuple storage, created by the executor. All tuples
/// have a distribution key.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VirtualTable {
    /// List of the columns.
    /// TODO: Make it `VTableColumn` (not containing `name` field) instead of a `Column`.
    columns: Vec<Column>,
    /// "Raw" tuples (list of values)
    tuples: Vec<VTableTuple>,
    /// Unique table name (we need to generate it ourselves).
    name: Option<SmolStr>,
    /// Column positions that form a primary key.
    primary_key: Option<Vec<ColumnPosition>>,
    /// Columns that are unique together and not NULL, set by
    /// [`crate::ir::transformation::redistribution::MotionOpcode::TempTableKey`],
    /// or none. The temporary table on the storage uses them as its primary
    /// key.
    temp_table_key: Vec<ColumnPosition>,
    /// Index groups tuples by the buckets:
    /// the key is a bucket id, the value is a list of positions
    /// in the `tuples` list corresponding to the bucket.
    bucket_index: VTableIndex,
}

/// Facade for `Column` class.
/// Idea is to restrict caller's ability to add a custom name to a column
/// (as soon as it's generated automatically).
#[derive(PartialEq, Debug, Eq, Clone)]
pub struct VTableColumn {
    pub r#type: DerivedType,
    pub role: ColumnRole,
    pub is_nullable: bool,
}

impl Default for VirtualTable {
    fn default() -> Self {
        Self::new()
    }
}

impl Display for VirtualTable {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        for col in &self.columns {
            write!(f, "{col:?}, ")?;
        }
        writeln!(f)?;
        for row in &self.tuples {
            writeln!(f, "{row:?}")?;
        }
        writeln!(f)
    }
}

pub struct VirtualTableTupleEncoder<'e> {
    tuple: &'e VTableTuple,
    pk: u64,
}

impl<'e> VirtualTableTupleEncoder<'e> {
    pub fn new(tuple: &'e VTableTuple, pk: u64) -> Self {
        Self { tuple, pk }
    }
}

impl MsgpackEncode for VirtualTableTupleEncoder<'_> {
    fn encode_into(&self, w: &mut impl Write) -> IoResult<()> {
        write_array_len(w, (self.tuple.len() + 1) as u32)?;
        for elem in self.tuple {
            elem.encode(w, &msgpack::Context::DEFAULT)
                .map_err(IoError::other)?;
        }
        write_uint(w, self.pk)?;

        Ok(())
    }
}

#[must_use]
#[inline]
#[allow(clippy::module_name_repetitions)]
pub fn vtable_indexed_column_name(index: usize) -> SmolStr {
    format_smolstr!("COL_{index}")
}

impl VirtualTable {
    #[must_use]
    pub fn new() -> Self {
        VirtualTable {
            columns: vec![],
            tuples: vec![],
            name: None,
            primary_key: None,
            temp_table_key: Vec::new(),
            bucket_index: VTableIndex::new(),
        }
    }

    pub fn with_columns(columns: Vec<Column>) -> Self {
        VirtualTable {
            columns,
            tuples: vec![],
            name: None,
            primary_key: None,
            temp_table_key: Vec::new(),
            bucket_index: VTableIndex::new(),
        }
    }

    /// Add column to virtual table
    pub fn add_column(&mut self, vtable_col: VTableColumn) {
        let col = Column {
            name: vtable_indexed_column_name(self.columns.len() + 1),
            r#type: vtable_col.r#type,
            role: vtable_col.role,
            is_nullable: vtable_col.is_nullable,
        };
        self.columns.push(col);
    }

    /// Adds a tuple of values to virtual table
    ///
    /// # Errors
    /// Returns IR `Value` transformation error
    pub fn add_tuple(&mut self, tuple: VTableTuple) {
        self.tuples.push(tuple);
    }

    /// Gets a virtual table tuples list
    #[must_use]
    pub fn get_tuples(&self) -> &[VTableTuple] {
        &self.tuples
    }

    /// Retrieve value types of virtual table tuples.
    pub fn get_types(
        &self,
    ) -> impl Iterator<Item = impl ExactSizeIterator<Item = DerivedType> + use<'_>> + use<'_> {
        self.get_tuples()
            .iter()
            .map(|tuple| tuple.iter().map(|v| v.get_type()))
    }

    /// Gets a mutable virtual table tuples list
    #[must_use]
    pub fn get_mut_tuples(&mut self) -> &mut Vec<VTableTuple> {
        &mut self.tuples
    }

    /// Given a vec of [(`is_nullable`, `correct_type`)], fix metadata of each value in the tuples.
    pub fn cast_values(&mut self, fixed_types: &[(bool, DerivedType)]) -> Result<(), SbroadError> {
        for tuple in self.get_mut_tuples() {
            for (i, v) in tuple.iter_mut().enumerate() {
                let (_, ty) = fixed_types.get(i).expect("Type expected.");
                let cast_value = v.cast_and_encode(ty)?;
                match cast_value {
                    EncodedValue::Ref(_) => {
                        // Value type is already ok.
                    }
                    EncodedValue::Owned(v_o) => *v = v_o,
                }
            }
        }
        for (i, (is_nullable, ty)) in fixed_types.iter().enumerate() {
            let current_column_mut = self
                .get_mut_columns()
                .get_mut(i)
                .expect("Vtable column not found.");
            current_column_mut.is_nullable = *is_nullable;
            current_column_mut.r#type = *ty;
        }
        Ok(())
    }

    /// Gets virtual table columns list
    #[must_use]
    pub fn get_columns(&self) -> &[Column] {
        &self.columns
    }

    /// Gets virtual table columns list
    #[must_use]
    pub fn get_mut_columns(&mut self) -> &mut Vec<Column> {
        &mut self.columns
    }

    /// Gets virtual table's bucket index
    #[must_use]
    pub fn get_bucket_index(&self) -> &HashMap<u64, Vec<usize>, RepeatableState> {
        &self.bucket_index.value
    }

    /// Gets virtual table mutable bucket index
    #[must_use]
    pub fn get_mut_bucket_index(&mut self) -> &mut HashMap<u64, Vec<usize>, RepeatableState> {
        &mut self.bucket_index.value
    }

    /// Set vtable index
    pub fn set_bucket_index(&mut self, index: HashMap<u64, Vec<usize>, RepeatableState>) {
        self.bucket_index = index.into();
    }

    /// Set vtable alias name
    ///
    /// # Errors
    /// - Try to set an empty alias name to the virtual table.
    pub fn set_alias(&mut self, name: &str) {
        self.name = Some(SmolStr::from(name));
    }

    /// Set the columns that are unique together and not NULL in all the
    /// tuples.
    pub fn set_temp_table_key(&mut self, positions: Vec<ColumnPosition>) {
        self.temp_table_key = positions;
    }

    /// The columns that are unique together and not NULL in all the tuples.
    #[must_use]
    pub fn temp_table_key(&self) -> &[ColumnPosition] {
        &self.temp_table_key
    }

    /// Get vtable alias name
    #[must_use]
    pub fn get_alias(&self) -> Option<&SmolStr> {
        self.name.as_ref()
    }

    /// Create a new virtual table from the original one with
    /// a list of tuples corresponding only to the passed buckets.
    ///
    /// # Errors
    /// - bucket index is corrupted
    pub fn new_with_buckets(&self, bucket_ids: &[u64]) -> Result<Self, SbroadError> {
        let mut result = Self::new();
        result.columns.clone_from(&self.columns);
        result.name.clone_from(&self.name);
        result.primary_key.clone_from(&self.primary_key);
        result.temp_table_key.clone_from(&self.temp_table_key);

        // Pre-calculate total tuples needed
        let total_tuples: usize = bucket_ids
            .iter()
            .filter_map(|id| self.get_bucket_index().get(id))
            .map(|pointers| pointers.len())
            .sum();

        result.tuples.reserve(total_tuples);

        for bucket_id in bucket_ids {
            if let Some(pointers) = self.get_bucket_index().get(bucket_id) {
                let start_idx = result.tuples.len();
                let mut new_pointers: Vec<usize> = Vec::with_capacity(pointers.len());

                for (i, &pointer) in pointers.iter().enumerate() {
                    let tuple = self.tuples.get(pointer).ok_or_else(|| {
                        SbroadError::Invalid(
                            Entity::VirtualTable,
                            Some(format_smolstr!(
                                "Tuple with position {pointer} in the bucket index not found"
                            )),
                        )
                    })?;
                    result.tuples.push(tuple.clone());
                    new_pointers.push(start_idx + i);
                }

                result
                    .get_mut_bucket_index()
                    .insert(*bucket_id, new_pointers);
            }
        }
        Ok(result)
    }

    /// Reshard a virtual table (i.e. build a bucket index).
    ///
    /// # Errors
    /// - Motion key is invalid.
    pub fn reshard(
        &mut self,
        motion_key: &MotionKey,
        runtime: &impl Sharding,
    ) -> Result<(), SbroadError> {
        let mut index = HashMap::with_hasher(RepeatableState);
        let mut buf = KeyBuf::new();
        for (pos, tuple) in self.get_tuples().iter().enumerate() {
            let mut shard_key_tuple: Vec<&Value> = Vec::new();
            for target in &motion_key.targets {
                match target {
                    Target::Reference(col_idx) => {
                        let part = tuple.get(*col_idx).ok_or_else(|| {
                        SbroadError::NotFound(
                            Entity::DistributionKey,
                            format_smolstr!(
                                "failed to find a distribution key column {pos} in the tuple {tuple:?}."
                            ),
                        )
                    })?;
                        shard_key_tuple.push(part);
                    }
                    Target::Value(ref value) => {
                        shard_key_tuple.push(value);
                    }
                }
            }
            let bucket_id = runtime.determine_bucket_id_with_buf(&shard_key_tuple, &mut buf)?;
            match index.entry(bucket_id) {
                Entry::Vacant(entry) => {
                    entry.insert(vec![pos]);
                }
                Entry::Occupied(entry) => {
                    entry.into_mut().push(pos);
                }
            }
        }

        self.set_bucket_index(index);
        Ok(())
    }

    /// Set primary key in the virtual table.
    ///
    /// # Errors
    /// - primary key refers invalid column positions
    pub fn set_primary_key(&mut self, pk: &[ColumnPosition]) -> Result<(), SbroadError> {
        for pos in pk {
            if pos >= &self.columns.len() {
                return Err(SbroadError::NotFound(
                    Entity::Column,
                    format_smolstr!(
                        "primary key in the virtual table {:?} contains invalid position {pos}.",
                        self.name
                    ),
                ));
            }
        }
        self.primary_key = Some(pk.to_vec());
        Ok(())
    }

    /// Get primary key in the virtual table.
    ///
    /// # Errors
    /// - primary key refers invalid column positions
    pub fn get_primary_key(&self) -> Result<&[ColumnPosition], SbroadError> {
        if let Some(cols) = &self.primary_key {
            return Ok(cols);
        }
        Err(SbroadError::Invalid(
            Entity::VirtualTable,
            Some("expected to have primary key!".into()),
        ))
    }

    /// Helper logic of `rearrange_for_update` related to creation of delete tuples.
    /// For more details see `rearrange_for_update`.
    fn create_delete_tuples(
        &mut self,
        runtime: &(impl Sharding + Sized),
        old_shard_columns_len: usize,
    ) -> Result<(Vec<VTableTuple>, VTableIndex), SbroadError> {
        let mut index = VTableIndex::new();
        let delete_tuple_pattern: TupleBuilderPattern = {
            let pk_positions = self.get_primary_key()?;
            let mut res = Vec::with_capacity(old_shard_columns_len + pk_positions.len());
            for pos in pk_positions {
                res.push(TupleBuilderCommand::TakePosition(*pos));
            }
            res
        };
        let mut delete_tuple: VTableTuple = vec![Value::Null; delete_tuple_pattern.len()];
        let mut delete_tuples: Vec<VTableTuple> = Vec::with_capacity(self.get_tuples().len());
        let tuples_len = self.get_tuples().len();
        let mut buf = KeyBuf::new();
        for (pos, insert_tuple) in self.get_mut_tuples().iter_mut().enumerate() {
            for (idx, c) in delete_tuple_pattern.iter().enumerate() {
                if let TupleBuilderCommand::TakePosition(pos) = c {
                    let value = insert_tuple.get(*pos).ok_or_else(|| {
                        SbroadError::Invalid(
                            Entity::TupleBuilderCommand,
                            Some(format_smolstr!(
                                "expected position {pos} with tuple len: {}",
                                insert_tuple.len()
                            )),
                        )
                    })?;
                    if let Some(elem) = delete_tuple.get_mut(idx) {
                        *elem = value.clone();
                    }
                };
            }
            let mut old_shard_key: VTableTuple = Vec::with_capacity(old_shard_columns_len);
            for _ in 0..old_shard_columns_len {
                // Note that we are getting values from the end of `insert_tuple` using `pop` method
                // as soon as `old_shard_key_columns` are located in the end of `insert_tuple`
                let Some(v) = insert_tuple.pop() else {
                    return Err(SbroadError::Invalid(
                        Entity::MotionOpcode,
                        Some(format_smolstr!(
                            "invalid number of old shard columns: {old_shard_columns_len}"
                        )),
                    ));
                };
                old_shard_key.push(v);
            }

            // When popping we got these keys in reverse order. That's why we need to use `reverse`.
            old_shard_key.reverse();
            let bucket_id = runtime.determine_bucket_id_with_buf(
                &old_shard_key.iter().collect::<Vec<&Value>>(),
                &mut buf,
            )?;
            index.add_entry(bucket_id, tuples_len + pos);
            delete_tuples.push(delete_tuple.clone());
        }

        Ok((delete_tuples, index))
    }

    /// Rearrange virtual table under sharded `Update`.
    ///
    /// For more details, see `UpdateStrategy`.
    ///
    /// # Tuple format
    /// Each tuple in table will be used to create delete tuple
    /// and will be transformed to insert tuple itself.
    ///
    /// Original tuple format:
    /// ```text
    /// table_columns, old_shard_key_columns
    /// ```
    ///
    /// Insert tuple:
    /// ```text
    /// table_columns
    /// ```
    /// Bucket is calculated using `new_shard_columns_positions` and
    /// values from `table_columns`.
    ///
    /// Delete tuple:
    /// ```text
    /// pk_columns
    /// ```
    /// Values of `pk_columns` are taken from `table_columns`.
    /// Bucket is calculated using `old_shard_key_columns`.
    ///
    /// # Errors
    /// - invalid len of old shard key
    /// - invalid new shard key positions
    pub fn rearrange_for_update(
        &mut self,
        runtime: &(impl Sharding + Sized),
        old_shard_columns_len: usize,
        new_shard_columns_positions: &Vec<ColumnPosition>,
    ) -> Result<Option<usize>, SbroadError> {
        if new_shard_columns_positions.is_empty() {
            return Err(SbroadError::Invalid(
                Entity::Update,
                Some("No positions for new shard key!".into()),
            ));
        }
        if old_shard_columns_len == 0 {
            return Err(SbroadError::Invalid(
                Entity::Update,
                Some("Invalid len of old shard key: 0".into()),
            ));
        }
        if self.tuples.is_empty() {
            return Ok(None);
        };
        let (delete_tuples, mut index) =
            self.create_delete_tuples(runtime, old_shard_columns_len)?;

        // Index insert tuple, using new shard key values.
        let mut buf = KeyBuf::new();
        for (pointer, update_tuple) in self.get_mut_tuples().iter_mut().enumerate() {
            let mut update_tuple_shard_key = Vec::with_capacity(new_shard_columns_positions.len());
            for pos in new_shard_columns_positions {
                let value = update_tuple.get(*pos).ok_or_else(|| {
                    SbroadError::Invalid(
                        Entity::TupleBuilderCommand,
                        Some(format_smolstr!(
                            "invalid pos: {pos} for update tuple with len: {}",
                            update_tuple.len()
                        )),
                    )
                })?;
                update_tuple_shard_key.push(value);
            }
            let bucket_id =
                runtime.determine_bucket_id_with_buf(&update_tuple_shard_key, &mut buf)?;
            index.add_entry(bucket_id, pointer);
        }
        let delete_tuple_len = delete_tuples.first().map(Vec::len);
        self.set_bucket_index(index.value);
        self.get_mut_tuples().extend(delete_tuples);
        Ok(delete_tuple_len)
    }

    /// Adds rows that are not present in `Self`
    /// from another virtual table.
    ///
    /// Assumptions:
    /// 1. All columns from `from_vtable` are located in
    ///    a row from the beginning of the current vtable's columns.
    ///
    /// # Errors
    /// - invalid arguments
    pub fn add_missing_rows(&mut self, from_vtable: &Rc<VirtualTable>) -> Result<(), SbroadError> {
        if from_vtable.columns.len() >= self.columns.len() {
            return Err(SbroadError::UnexpectedNumberOfValues(
                "from vtable must have less columns then self vtable!".into(),
            ));
        }
        let mut current_tuples: AHashSet<&[Value]> = AHashSet::with_capacity(self.tuples.len());

        let key_tuple_len = from_vtable.columns.len();
        for tuple in &self.tuples {
            let key_tuple = &tuple[..key_tuple_len];
            current_tuples.insert(key_tuple);
        }
        current_tuples.shrink_to_fit();

        let estimated_capacity = from_vtable.tuples.len().saturating_sub(self.tuples.len());
        let mut missing_tuples: HashMap<VTableTuple, usize, RepeatableState> =
            HashMap::with_capacity_and_hasher(estimated_capacity, RepeatableState);
        let mut missing_tuples_cnt: usize = 0;
        for tuple in &from_vtable.tuples {
            if !current_tuples.contains(&tuple[..]) {
                if let Some(cnt) = missing_tuples.get_mut(tuple) {
                    *cnt += 1;
                } else {
                    missing_tuples.insert(tuple.clone(), 1);
                }
            }
            missing_tuples_cnt += 1;
        }

        let move_to_slice = |dst: &mut [Value], src: Vec<Value>| {
            for (to, from) in dst.iter_mut().zip(src) {
                *to = from;
            }
        };

        self.tuples.reserve(missing_tuples_cnt);
        for (key_tuple, count) in missing_tuples {
            let mut joined_tuple = vec![Value::Null; self.columns.len()];
            move_to_slice(&mut joined_tuple[0..key_tuple_len], key_tuple);
            for _ in 0..count - 1 {
                self.tuples.push(joined_tuple.clone());
            }
            self.tuples.push(joined_tuple);
        }

        Ok(())
    }

    /// Removes duplicate rows. The rows come out sorted, so the input order is not kept.
    ///
    /// WARNING: does not update the bucket index. Call it only before the index is built.
    pub fn remove_duplicates(&mut self) {
        self.tuples.sort_unstable_by(dedup_cmp);
        self.tuples.dedup_by(|a, b| dedup_cmp(a, b).is_eq());
    }

    pub fn dump_mp<'alias, 'port>(
        &self,
        aliases: impl Iterator<Item = &'alias str>,
        port: &mut impl Port<'port>,
        with_metadata: bool,
    ) -> IoResult<()> {
        if with_metadata {
            let mut meta_mp: Vec<u8> = Vec::new();
            let Ok(len) = u32::try_from(self.columns.len()) else {
                return Err(IoError::other("too many columns in vtable"));
            };
            write_array_len(&mut meta_mp, len)?;
            for (col, alias) in self.columns.iter().zip(aliases) {
                write_map_len(&mut meta_mp, 2)?;
                write_str(&mut meta_mp, "name")?;
                write_str(&mut meta_mp, alias)?;
                write_str(&mut meta_mp, "type")?;
                write_str(&mut meta_mp, &metadata_type_name(col.r#type))?;
            }
            port.add_mp(meta_mp.as_slice());
        }

        for tuple in &self.tuples {
            let mp = msgpack::encode(tuple);
            port.add_mp(mp.as_slice());
        }

        Ok(())
    }

    pub(crate) fn add_mp_unchecked(&mut self, mp: &[u8]) -> IoResult<()> {
        let tuple: Vec<Value> = tarantool::msgpack::decode(mp).map_err(IoError::other)?;
        self.add_tuple(tuple);
        Ok(())
    }
}

impl Write for VirtualTable {
    fn write(&mut self, buf: &[u8]) -> IoResult<usize> {
        // Decode a single tuple encoded as msgpack array and append to the virtual table
        let mut tuple: Vec<Value> = tarantool::msgpack::decode(buf).map_err(|e| {
            // `Value` has no map, as in `_pico_table.format`. Name it instead of
            // the decoder internals.
            match rmpv::decode::read_value(&mut &buf[..]) {
                Ok(value) if contains_map(&value) => IoError::other(
                    "a map cannot be sent between instances, select its fields \
                     instead, for example value['name']::text",
                ),
                _ => IoError::other(e),
            }
        })?;
        // When msgpack has been formed from Lua dump callback in the executor's
        // port, its last NULLs are omitted. We need to add them back.
        if tuple.len() < self.columns.len() {
            // Resize also checks sizes, but we don't want to truncate the tuple.
            // It will be harder to debug.
            tuple.resize(self.columns.len(), Value::Null);
        }

        for (i, value) in tuple.iter_mut().enumerate() {
            let Some(col) = self.columns.get(i) else {
                unreachable!("column sizes should be equal")
            };

            if value.get_type() != col.r#type {
                if let Some(ty) = col.r#type.get() {
                    *value = std::mem::take(value).cast(*ty).map_err(IoError::other)?;
                };
            }
        }
        self.add_tuple(tuple);
        Ok(buf.len())
    }

    fn flush(&mut self) -> IoResult<()> {
        Ok(())
    }
}

fn contains_map(value: &rmpv::Value) -> bool {
    match value {
        rmpv::Value::Map(_) => true,
        rmpv::Value::Array(values) => values.iter().any(contains_map),
        _ => false,
    }
}

pub use crate::ir::types::calculate_unified_types;

/// Map of { motion_id -> corresponding virtual table }
pub type VirtualTableMap = FxHashMap<NodeId, Rc<VirtualTable>>;

#[cfg(test)]
mod tests;
