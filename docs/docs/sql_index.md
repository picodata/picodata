# Команды и термины SQL

<style>
h1,
form {
    column-span: all;
}

article {
    column-count: 3;
}

@media screen and (max-width: 59.984375em) {
    article {
        column-count: 2;
    }
}

@media screen and (max-width: 30em) {
    article {
        column-count: 1;
    }
}

article > p {
    margin-block-start: unset;
    break-after: avoid;
}

article.md-typeset.md-typeset ul {
    break-inside: avoid;
    list-style-type: none;
    margin-left: 0;
    li {
        margin-left: 0;
    }
}
</style>

<b>_</b>

* [_PICO_BUCKET](reference/sql/_pico_bucket.md)

<b>A</b>

* [ABS](reference/sql/abs.md)
* [ALTER INDEX](reference/sql/alter_index.md)
* [ALTER PLUGIN](reference/sql/alter_plugin.md)
* [ALTER PROCEDURE](reference/sql/alter_procedure.md)
* [ALTER SYSTEM](reference/sql/alter_system.md)
* [ALTER TABLE](reference/sql/alter_table.md)
* [ALTER USER](reference/sql/alter_user.md)
* [AUDIT POLICY](reference/sql/audit_policy.md)
* [AVG](reference/sql/avg.md)

<b>B</b>

* [BACKUP](reference/sql/backup.md)
* [BOOLEAN](reference/sql_types.md#boolean)
* [BUCKETS](reference/sql/explain_facets/buckets.md)

<b>C</b>

* [CALL](reference/sql/call.md)
* [CASE](reference/sql/case.md)
* [CAST](reference/sql/cast.md)
* [COALESCE](reference/sql/coalesce.md)
* [column](reference/sql/object.md)
* [CONTEXT](reference/sql/explain_facets/context.md)
* [COUNT](reference/sql/count.md)
* [CREATE INDEX](reference/sql/create_index.md)
* [CREATE PLUGIN](reference/sql/create_plugin.md)
* [CREATE PROCEDURE](reference/sql/create_procedure.md)
* [CREATE ROLE](reference/sql/create_role.md)
* [CREATE TABLE](reference/sql/create_table.md)
* [CREATE USER](reference/sql/create_user.md)
* [CREATE VIEW](reference/sql/create_view.md)
* [CROSS JOIN](reference/sql/join.md#cross_join)
* [CTE](reference/sql/with.md)
* [CURRENT_DATE](reference/sql/current_date.md)
* [CURRENT_TIMESTAMP](reference/sql/current_timestamp.md)
* [CURRENT_USER](reference/sql/current_user.md)

<b>D</b>

* [DATETIME](reference/sql_types.md#datetime)
* [DCL](reference/sql/dcl.md)
* [DDL](reference/sql/ddl.md)
* [DECIMAL](reference/sql_types.md#decimal)
* [DELETE](reference/sql/delete.md)
* [DISCARD](reference/sql/discard.md)
* [DISTINCT](reference/sql/select.md#params)
* [DML](reference/sql/dml.md)
* [DO](reference/sql/transactions.md)
* [DOUBLE](reference/sql_types.md#double)
* [DQL](reference/sql/dql.md)
* [DROP INDEX](reference/sql/drop_index.md)
* [DROP PLUGIN](reference/sql/drop_plugin.md)
* [DROP PROCEDURE](reference/sql/drop_procedure.md)
* [DROP ROLE](reference/sql/drop_role.md)
* [DROP TABLE](reference/sql/drop_table.md)
* [DROP USER](reference/sql/drop_user.md)
* [DROP VIEW](reference/sql/drop_view.md)

<b>E</b>

* [EXCEPT DISTINCT](reference/sql/select.md#except_with_subquery)
* [execution plan](overview/glossary.md#execution_plan)
* [EXPLAIN](reference/sql/explain.md)
* [expression](reference/sql/groupby.md#expression)

<b>F</b>

* [FORMAT](reference/sql/format.md)
* [FORWARD](reference/sql/explain_facets/forward.md)

<b>G</b>

* [GENERATE_SERIES](reference/sql/generate_series.md)
* [GRANT](reference/sql/grant.md)
* [GROUP BY](reference/sql/select.md#filter_and_group)
* [GROUP_CONCAT](reference/sql/group_concat.md)

<b>I</b>

* [IF](reference/sql/if.md)
* [ILIKE](reference/sql/ilike.md)
* [INDEXED BY](reference/sql/indexed_by.md)
* [INNER JOIN](reference/sql/join.md#inner_join)
* [INSERT](reference/sql/insert.md)
* [INTEGER](reference/sql_types.md#integer)

<b>J</b>

* [JOIN](reference/sql/join.md)
* [JSON_EXTRACT_PATH](reference/sql/json_extract_path.md)

<b>L</b>

* [LAST_VALUE](reference/sql/last_value.md)
* [LEFT OUTER JOIN](reference/sql/join.md#left_join)
* [LET](reference/sql/let.md)
* [LIKE](reference/sql/like.md)
* [LIMIT](reference/sql/select.md#params)
* [LIMIT ALL](reference/sql/select.md#params)
* [LIMIT NULL](reference/sql/select.md#params)
* [LOCALTIMESTAMP](reference/sql/localtimestamp.md)
* [LOGICAL](reference/sql/explain_facets/logical.md)
* [LOWER](reference/sql/lower.md)

<b>M</b>

* [MAX](reference/sql/max.md)
* [MIN](reference/sql/min.md)
* [motion](reference/sql/explain_facets/logical.md#data_motion_types)

<b>O</b>

* [object](reference/sql/object.md)
* [opcode](overview/glossary.md#opcode)

<b>P</b>

* [PICO_CONFIG_FILE_PATH](reference/sql/pico_config_file_path.md)
* [PICO_INSTANCE_DIR](reference/sql/pico_instance_dir.md)
* [PICO_INSTANCE_HEALTH_STATUS](reference/sql/pico_instance_health_status.md)
* [PICO_INSTANCE_NAME](reference/sql/pico_instance_name.md)
* [PICO_INSTANCE_UUID](reference/sql/pico_instance_uuid.md)
* [PICO_LOG_LEVEL](reference/sql/pico_log_level.md)
* [PICO_LOG_LEVEL_MAP](reference/sql/pico_log_level_map.md)
* [PICO_NUM_PRETTY](reference/sql/pico_num_pretty.md)
* [PICO_RAFT_LEADER_ID](reference/sql/pico_raft_leader_id.md)
* [PICO_RAFT_LEADER_UUID](reference/sql/pico_raft_leader_uuid.md)
* [PICO_REPLICASET_NAME](reference/sql/pico_replicaset_name.md)
* [PICO_SIZE_PRETTY](reference/sql/pico_size_pretty.md)
* [PICO_SQL_PRETTY](reference/sql/pico_sql_pretty.md)
* [PICO_TIER_NAME](reference/sql/pico_tier_name.md)
* [plugin](architecture/plugins.md)
* [procedure](admin/access_control.md#proc_access)
* [projection](reference/sql/explain_facets/logical.md#query-with-scan)

<b>R</b>

* [RAW](reference/sql/explain_facets/raw.md)
* [RETURN QUERY](reference/sql/return_query.md)
* [REVOKE](reference/sql/revoke.md)
* [role](admin/access_control.md#role_model)
* [ROW_NUMBER](reference/sql/row_number.md)

<b>S</b>

* [scan](reference/sql/explain_facets/logical.md#query-with-scan)
* [SELECT](reference/sql/select.md)
* [sharding key](overview/glossary.md#sharding_key)
* [slice](reference/sql/array_slice.md)
* [stored procedure](overview/glossary.md#stored_procedure)
* [STRING_AGG](reference/sql/string_agg.md)
* [SUBSTR](reference/sql/substr.md)
* [SUBSTRING](reference/sql/substring.md)
* [SUM](reference/sql/sum.md)

<b>T</b>

* [table](overview/glossary.md#table)
* [TEXT](reference/sql_types.md#text)
* [TO_CHAR](reference/sql/to_char.md)
* [TO_DATE](reference/sql/to_date.md)
* [TOTAL](reference/sql/total.md)
* [TRIM](reference/sql/trim.md)
* [TRUNCATE TABLE](reference/sql/truncate_table.md)
* [type](reference/sql_types.md)

<b>U</b>

* [UNION](reference/sql/select.md#params)
* [UNION ALL](reference/sql/select.md#params)
* [UNNEST](reference/sql/unnest.md)
* [UNSIGNED](reference/sql_types.md#unsigned)
* [UPDATE](reference/sql/update.md)
* [UPPER](reference/sql/lower.md)
* [UPSERT](reference/sql/iocdu.md)
* [user](admin/access_control.md#users)
* [UUID](reference/sql_types.md#uuid)

<b>V</b>

* [VALUES](reference/sql/values.md)
* [VARCHAR](reference/sql_types.md#text)
* [version](reference/sql/version.md)

<b>W</b>

* [WHERE](reference/sql/select.md#select_with_filter)
* [window function](reference/sql/window.md)
