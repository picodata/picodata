/// Adapter trait for encoding data into msgpack format
pub trait MsgpackEncode {
    fn encode_into(&self, w: &mut impl std::io::Write) -> std::io::Result<()>;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum ColumnType {
    Map = 0,
    Boolean,
    Datetime,
    Decimal,
    Double,
    Integer,
    String,
    Uuid,
    Any,
    Array,
    Scalar,
    Json,
}

impl TryFrom<u8> for ColumnType {
    type Error = String;

    fn try_from(value: u8) -> Result<Self, Self::Error> {
        let t = match value {
            0 => ColumnType::Map,
            1 => ColumnType::Boolean,
            2 => ColumnType::Datetime,
            3 => ColumnType::Decimal,
            4 => ColumnType::Double,
            5 => ColumnType::Integer,
            6 => ColumnType::String,
            7 => ColumnType::Uuid,
            8 => ColumnType::Any,
            9 => ColumnType::Array,
            10 => ColumnType::Scalar,
            11 => ColumnType::Json,
            _ => return Err(format!("Unknown column type: {value}")),
        };

        Ok(t)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DQLOptions {
    pub sql_motion_row_max: u64,
    pub sql_vdbe_opcode_max: u64,
}

/// A DQL request of the router to a storage.
///
/// The router gives iterators over its plan and virtual tables, the storage
/// gets cursors over the received message, see
/// [`crate::dql::DecodedDqlPacket`]. Only the maps and the rows are read
/// lazily; `decode` reads the other fields at once.
#[derive(Clone)]
pub struct DqlPacket<T, I, V, P> {
    /// Versions of the tables the statement reads, by table id.
    pub table_schema_info: T,
    /// Versions of the indexes the statement uses, by `[table id, index id]`.
    pub index_schema_info: I,
    pub plan_id: u64,
    pub sender_id: u64,
    /// Rows of the virtual tables, by the name of the temporary table.
    pub vtables: V,
    pub options: DQLOptions,
    /// The parameters, a msgpack array.
    pub params: P,
}

/// The reply to a storage that does not have the statement in its cache.
///
/// Like [`DqlPacket`], it is generic over its maps: the router gives
/// iterators over its plan, the storage gets cursors over the received
/// message, see [`crate::dql::DecodedDqlCacheMissPacket`].
#[derive(Clone)]
pub struct DqlCacheMissPacket<'a, T, I, M> {
    pub table_schema_info: T,
    pub index_schema_info: I,
    /// Column names and types of the virtual tables and the positions of
    /// their temp table key columns, by the name of the temporary table.
    pub vtables_metadata: M,
    pub sql: &'a str,
}

#[cfg(test)]
pub(crate) mod test {
    use super::*;
    use crate::dql::DecodedDqlPacket;
    use std::collections::HashMap;
    use std::io::Write;

    pub(crate) struct TestUintArrayEncoder<'e> {
        data: &'e [u64],
    }

    impl<'e> TestUintArrayEncoder<'e> {
        pub fn new(data: &'e [u64]) -> Self {
            Self { data }
        }
    }

    impl MsgpackEncode for TestUintArrayEncoder<'_> {
        fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
            rmp::encode::write_array_len(w, self.data.len() as u32)?;

            for param in self.data {
                rmp::encode::write_uint(w, *param)?;
            }

            Ok(())
        }
    }

    struct TestTupleEncoder<'e> {
        data: &'e Vec<u64>,
        pk: u64,
    }

    impl<'e> TestTupleEncoder<'e> {
        pub fn new(data: &'e Vec<u64>, pk: u64) -> Self {
            Self { data, pk }
        }
    }

    impl MsgpackEncode for TestTupleEncoder<'_> {
        fn encode_into(&self, w: &mut impl Write) -> std::io::Result<()> {
            rmp::encode::write_array_len(w, (self.data.len() + 1) as u32)?;

            for elem in self.data {
                rmp::encode::write_uint(w, *elem)?;
            }
            rmp::encode::write_uint(w, self.pk)?;

            Ok(())
        }
    }

    pub struct TestDQLEncoderBuilder {
        encoder: TestDQLDataSource,
    }

    impl TestDQLEncoderBuilder {
        pub fn new() -> Self {
            TestDQLEncoderBuilder {
                encoder: TestDQLDataSource::default(),
            }
        }

        pub fn build(self) -> TestDQLDataSource {
            self.encoder
        }

        pub fn set_schema_info(
            mut self,
            schema_info: (HashMap<u32, u64>, HashMap<[u32; 2], u64>),
        ) -> Self {
            self.encoder.schema_info = schema_info;
            self
        }
        pub fn set_plan_id(mut self, plan_id: u64) -> Self {
            self.encoder.plan_id = plan_id;
            self
        }
        pub fn set_sender_id(mut self, sender_id: u64) -> Self {
            self.encoder.sender_id = sender_id;
            self
        }
        pub fn set_meta(mut self, meta: HashMap<String, TestVTableMeta>) -> Self {
            self.encoder.meta = meta;
            self
        }
        pub fn set_sql(mut self, sql: String) -> Self {
            self.encoder.sql = sql;
            self
        }
        pub fn set_request_id(mut self, request_id: String) -> Self {
            self.encoder.request_id = request_id;
            self
        }
        pub fn set_vtables(mut self, vtables: HashMap<String, Vec<Vec<u64>>>) -> Self {
            self.encoder.vtables = vtables;
            self
        }
        pub fn set_options(mut self, options: DQLOptions) -> Self {
            self.encoder.options = options;
            self
        }
        pub fn set_params(mut self, params: Vec<u64>) -> Self {
            self.encoder.params = params;
            self
        }
    }

    /// Columns and the primary key columns of a virtual table.
    pub type TestVTableMeta = (Vec<(String, ColumnType)>, Vec<usize>);

    #[derive(Default)]
    pub struct TestDQLDataSource {
        pub schema_info: (HashMap<u32, u64>, HashMap<[u32; 2], u64>),
        pub plan_id: u64,
        pub sender_id: u64,
        pub meta: HashMap<String, TestVTableMeta>,
        pub sql: String,
        pub request_id: String,
        pub vtables: HashMap<String, Vec<Vec<u64>>>,
        pub options: DQLOptions,
        pub params: Vec<u64>,
    }

    impl TestDQLDataSource {
        #[allow(clippy::type_complexity)]
        pub fn packet(
            &self,
        ) -> DqlPacket<
            impl ExactSizeIterator<Item = (u32, u64)> + Clone + '_,
            impl ExactSizeIterator<Item = ([u32; 2], u64)> + Clone + '_,
            impl ExactSizeIterator<
                    Item = (
                        &str,
                        impl ExactSizeIterator<Item = impl MsgpackEncode + '_> + '_,
                    ),
                > + Clone
                + '_,
            TestUintArrayEncoder<'_>,
        > {
            DqlPacket {
                table_schema_info: self.schema_info.0.iter().map(|(k, v)| (*k, *v)),
                index_schema_info: self.schema_info.1.iter().map(|(k, v)| (*k, *v)),
                plan_id: self.plan_id,
                sender_id: self.sender_id,
                vtables: self.vtables.iter().map(|(k, v)| {
                    let rows = v.iter().enumerate();
                    let rows = rows.map(|(pk, tuple)| TestTupleEncoder::new(tuple, pk as u64));
                    (k.as_str(), rows)
                }),
                options: self.options,
                params: TestUintArrayEncoder::new(&self.params),
            }
        }

        #[allow(clippy::type_complexity)]
        pub fn cache_miss_packet(
            &self,
        ) -> DqlCacheMissPacket<
            '_,
            impl ExactSizeIterator<Item = (u32, u64)> + Clone + '_,
            impl ExactSizeIterator<Item = ([u32; 2], u64)> + Clone + '_,
            impl ExactSizeIterator<
                    Item = (
                        &str,
                        impl ExactSizeIterator<Item = (&str, ColumnType)>,
                        &[usize],
                    ),
                > + Clone
                + '_,
        > {
            DqlCacheMissPacket {
                table_schema_info: self.schema_info.0.iter().map(|(k, v)| (*k, *v)),
                index_schema_info: self.schema_info.1.iter().map(|(k, v)| (*k, *v)),
                vtables_metadata: self.meta.iter().map(|(k, (columns, temp_table_key))| {
                    let columns = columns.iter().map(|(k, t)| (k.as_str(), *t));
                    (k.as_str(), columns, temp_table_key.as_slice())
                }),
                sql: &self.sql,
            }
        }
    }

    /// The DQL data that [`assert_test_dql_packet`] checks.
    pub fn test_dql_builder(plan_id: u64) -> TestDQLEncoderBuilder {
        TestDQLEncoderBuilder::new()
            .set_plan_id(plan_id)
            .set_schema_info((HashMap::from([(12, 138)]), HashMap::from([([12, 12], 138)])))
            .set_sender_id(42)
            .set_vtables(HashMap::from([(
                "_tmp_1302_".to_string(),
                vec![vec![1, 2, 3], vec![3, 2, 1]],
            )]))
            .set_options(DQLOptions {
                sql_motion_row_max: 123,
                sql_vdbe_opcode_max: 456,
            })
            .set_params(vec![138, 123, 432])
    }

    /// Checks a decoded packet against the data that the DML tests encode.
    pub fn assert_test_dql_packet(packet: DecodedDqlPacket<'_>, plan_id: u64) {
        let tables = packet.table_schema_info.map(Result::unwrap);
        assert_eq!(tables.collect::<Vec<_>>(), [(12, 138)]);
        let indexes = packet.index_schema_info.map(Result::unwrap);
        assert_eq!(indexes.collect::<Vec<_>>(), [([12, 12], 138)]);
        assert_eq!(packet.plan_id, plan_id);
        assert_eq!(packet.sender_id, 42);
        assert_eq!(packet.vtables.len(), 1);
        for vtable in packet.vtables {
            let (name, tuples) = vtable.unwrap();
            assert_eq!(name, "_tmp_1302_");
            let tuples = tuples.map(Result::unwrap).collect::<Vec<_>>();
            assert_eq!(tuples, [[148, 1, 2, 3, 0], [148, 3, 2, 1, 1]]);
        }
        assert_eq!(packet.options.sql_motion_row_max, 123);
        assert_eq!(packet.options.sql_vdbe_opcode_max, 456);
        assert_eq!(packet.params, vec![147, 204, 138, 123, 205, 1, 176]);
    }
}
