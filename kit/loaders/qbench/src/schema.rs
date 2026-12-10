//! The `logs` table: Arrow schema of the pool / sent batches, Quiver table spec, ClickHouse DDL,
//! Elasticsearch index settings + mapping.

use std::sync::Arc;

use arrow::datatypes::{DataType, Field, Schema, SchemaRef, TimeUnit};

pub const TABLE: &str = "logs";

/// Column names in pool order.
pub const COLUMNS: [&str; 11] = [
    "ts",
    "service",
    "host",
    "level",
    "status",
    "duration_ms",
    "path",
    "trace_id",
    "span_id",
    "message",
    "attrs",
];

/// Arrow schema of every batch qbench writes or sends. All fields are declared NOT NULL:
/// the generator never emits nulls, so ClickHouse's non-Nullable columns accept the batch
/// without `input_format_null_as_default`, and Quiver (which declares most columns nullable)
/// accepts a non-null field into a nullable column.
pub fn logs_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("ts", DataType::Timestamp(TimeUnit::Nanosecond, None), false),
        Field::new("service", DataType::Utf8, false),
        Field::new("host", DataType::Utf8, false),
        Field::new("level", DataType::Utf8, false),
        Field::new("status", DataType::UInt16, false),
        Field::new("duration_ms", DataType::Float64, false),
        Field::new("path", DataType::Utf8, false),
        Field::new("trace_id", DataType::Utf8, false),
        Field::new("span_id", DataType::Utf8, false),
        Field::new("message", DataType::Utf8, false),
        Field::new("attrs", DataType::Utf8, false),
    ]))
}

/// Quiver compact table spec (quiver/src/api/table_spec.rs grammar; `!` = NOT NULL).
pub fn quiver_table_spec() -> serde_json::Value {
    serde_json::json!({
        "name": TABLE,
        "timestamp_col": "ts",
        "clustering_key": ["service"],
        "blooms": ["trace_id"],
        "columns": {
            "ts": "timestamp",
            "service": "utf8!",
            "host": "utf8",
            "level": "utf8",
            "status": "u16",
            "duration_ms": "f64",
            "path": "utf8",
            "trace_id": "utf8",
            "span_id": "utf8",
            "message": "utf8",
            "attrs": "utf8"
        }
    })
}

/// ClickHouse DDL from SPEC.md, with the storage policy substituted.
/// `policy = "default"` keeps ClickHouse's own local-disk storage (no SETTINGS clause).
pub fn clickhouse_ddl(policy: &str) -> String {
    let settings = if policy == "default" { String::new() } else { format!("SETTINGS storage_policy = '{policy}'") };
    format!(
        "CREATE TABLE IF NOT EXISTS {TABLE} (\n\
         \x20 ts DateTime64(9) CODEC(Delta, ZSTD(3)),\n\
         \x20 service LowCardinality(String),\n\
         \x20 host LowCardinality(String),\n\
         \x20 level LowCardinality(String),\n\
         \x20 status UInt16,\n\
         \x20 duration_ms Float64,\n\
         \x20 path LowCardinality(String),\n\
         \x20 trace_id String CODEC(ZSTD(3)),\n\
         \x20 span_id String CODEC(ZSTD(3)),\n\
         \x20 message String CODEC(ZSTD(3)),\n\
         \x20 attrs String CODEC(ZSTD(3)),\n\
         \x20 INDEX idx_trace trace_id TYPE bloom_filter(0.01) GRANULARITY 1\n\
         ) ENGINE = MergeTree\n\
         PARTITION BY toDate(ts)\n\
         ORDER BY (service, ts)\n\
         {settings}"
    )
}

/// Elasticsearch: the field that holds `ts`. `index.mode: logsdb` requires the event time in
/// `@timestamp` (it injects a `@timestamp` mapping and rejects documents without it), so the
/// `ts` column is indexed as `@timestamp` (type date_nanos, full ns precision).
pub const ES_TS_FIELD: &str = "@timestamp";

/// JSON field name used for an Arrow column when indexing into Elasticsearch.
pub fn es_field_name(col: &str) -> &str {
    if col == "ts" { ES_TS_FIELD } else { col }
}

/// Elasticsearch index (create-index body) for `logs`, configured the way Elastic recommends
/// for logs: logsdb index mode (index sorting + best_compression codec + doc-value friendly
/// storage), 1 primary, 0 replicas, 30 s refresh, translog durability left at the default
/// `request` (a bulk is acked only after its translog is fsynced). The index sort mirrors the
/// other engines' clustering on (service, ts).
///
/// `_source` mode is NOT set: logsdb defaults to synthetic `_source`, which needs an
/// Enterprise licence; on the free Basic licence Elasticsearch falls back to stored
/// `_source` by itself. `setup` records the mode actually in effect.
pub fn elasticsearch_index_body() -> serde_json::Value {
    serde_json::json!({
        "settings": {
            "index": {
                "mode": "logsdb",
                "number_of_shards": 1,
                "number_of_replicas": 0,
                "refresh_interval": "30s",
                "sort.field": ["service", ES_TS_FIELD],
                "sort.order": ["asc", "asc"]
            }
        },
        "mappings": {
            "dynamic": "strict",
            "properties": {
                ES_TS_FIELD: {"type": "date_nanos"},
                "service": {"type": "keyword"},
                "host": {"type": "keyword"},
                "level": {"type": "keyword"},
                "status": {"type": "short"},
                "duration_ms": {"type": "double"},
                "path": {"type": "keyword"},
                "trace_id": {"type": "keyword"},
                "span_id": {"type": "keyword"},
                "message": {"type": "match_only_text"},
                // Opaque JSON-object string that no query filters or aggregates on: kept in
                // _source only (no inverted index, no doc values), like a plain String column.
                "attrs": {"type": "keyword", "index": false, "doc_values": false}
            }
        }
    })
}
