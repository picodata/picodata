use crate::catalog::pico_bucket::index_of_bucket_id_column;
use crate::catalog::pico_bucket::DEFAULT_BUCKET_ID_COLUMN_NAME;
use crate::catalog_cache::CatalogCache;
use crate::error_or_panic;
use crate::schema::Distribution;
use crate::storage::space_by_id_unchecked;
use crate::tlog;
use crate::traft::error::with_modified_message;
use crate::Result;
use picodata_plugin::util::DisplayAsHexBytesLimitted;
use smol_str::SmolStr;
use tarantool::error::Error as TntError;
use tarantool::error::IntoBoxError as _;
use tarantool::index::IndexId;
use tarantool::msgpack::ValueIter;
use tarantool::space::SpaceId;
use tarantool::transaction::transaction;
use tarantool::tuple::RawBytes;
use tarantool::tuple::TupleBuffer;

/// Helper struct which stores information about a sharded table relevant during
/// resharding.
#[derive(Debug, Clone, Default, PartialEq, Eq, Hash)]
pub struct ShardedTableInfo {
    /// Table id.
    pub id: SpaceId,

    /// Table name.
    pub name: SmolStr,

    /// Index id of the index over bucket ids.
    pub sharding_index_id: IndexId,

    /// Index of the column storing bucket id in the table's format.
    /// Used to extract bucket_id from table tuples.
    pub bucket_id_column_index: u32,
}

#[derive(Clone, Debug, ::serde::Serialize, ::serde::Deserialize, PartialEq, Eq)]
pub struct TableData {
    pub table_id: SpaceId,

    /// Msgpack encoded array of tuples from the given table
    #[serde(with = "serde_bytes")]
    pub tuples: TupleBuffer,
}
impl ::tarantool::tuple::Encode for TableData {}

/// Sharded tables of tier `my_tier_name` ordered by id, so that a walk over
/// their data resumes in the same order on every round.
pub fn lookup_sharded_table_info(
    catalog_cache: &CatalogCache,
    my_tier_name: &str,
) -> Vec<ShardedTableInfo> {
    let topology_ref = catalog_cache.get();

    let mut sharded_tables = vec![];
    for table_def in topology_ref.tables() {
        // Only these tables get a `bucket_id` index, see
        // `ddl_create_space_on_master`.
        let Distribution::ShardedImplicitly { tier, .. } = &table_def.distribution else {
            continue;
        };
        if tier != my_tier_name {
            continue;
        }

        // 0 is always the primary key
        let Some(primary_index) = topology_ref.index(table_def.id, 0) else {
            error_or_panic!("table '{}' has no primary index", table_def.name);
            continue;
        };
        // Same check as in `ddl_create_space_on_master`.
        let has_bucket_id_in_pk =
            (table_def.format.first()).is_some_and(|f| f.name == DEFAULT_BUCKET_ID_COLUMN_NAME);
        let bucket_id_column_index =
            index_of_bucket_id_column(primary_index, &table_def.format, has_bucket_id_in_pk);

        // The `bucket_id` index isn't in `_pico_index`. `ddl_create_space_on_master`
        // creates it as index 1 unless the primary key starts with the bucket id.
        let sharding_index_id = if has_bucket_id_in_pk { 0 } else { 1 };

        sharded_tables.push(ShardedTableInfo {
            id: table_def.id,
            name: table_def.name.clone(),
            sharding_index_id,
            bucket_id_column_index,
        });
    }

    sharded_tables.sort_unstable_by_key(|info| info.id);
    sharded_tables
}

pub fn delete_sharded_table_data(tables_keys: &[TableData]) -> Result<()> {
    let mut tuples_count = 0;
    let mut tables_count = 0;
    let t0 = std::time::Instant::now();
    transaction(|| -> Result<_> {
        for table_keys in tables_keys {
            tables_count += 1;

            let space = space_by_id_unchecked(table_keys.table_id);
            let keys = table_keys.tuples.as_ref();
            let keys = ValueIter::from_array(keys).map_err(TntError::from)?;
            tuples_count += keys.len().expect("ValueIter::from_array sets the length");

            for key in keys {
                if let Err(e) = space.delete(RawBytes::new(key)) {
                    let message = format!(
                        "failed to delete from table #{} key {}: {e}",
                        table_keys.table_id,
                        DisplayAsHexBytesLimitted(key),
                    );
                    return Err(with_modified_message(e.into_box_error(), message).into());
                }
            }
        }

        Ok(())
    })?;
    tlog!(
        Debug,
        "deleting transferred buckets took {:?} [{tables_count} tables, {tuples_count} tuples]",
        t0.elapsed(),
    );

    Ok(())
}
