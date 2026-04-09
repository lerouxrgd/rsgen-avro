#![allow(clippy::all)]
#![allow(dead_code)]

pub mod array_3d;
pub mod order_created;
pub mod complex;
pub mod decimals;
pub mod enums;
pub mod enums_casing;
pub mod enums_multiline_doc;
pub mod enums_sanitize;
pub mod fixed;
pub mod interop;
pub mod iso_datetime;
pub mod iso_datetime_plain;
pub mod logical_dates;
pub mod chrono_logical_dates;
pub mod map_default;
pub mod map_multiple_def;
pub mod mono_valued_union;
pub mod multi_valued_union;
pub mod multi_valued_union_map;
pub mod multi_valued_union_nested;
pub mod multi_valued_union_records;
pub mod multi_valued_union_with_avro_rs_unions;
pub mod nested_record_default;
pub mod nested_record_partial_default;
pub mod nullable;
pub mod nullable_bytes;
pub mod nullable_logical_dates;
pub mod nullable_chrono_logical_dates;
pub mod optional_array;
pub mod optional_arrays;
pub mod record;
pub mod record_default;
pub mod record_multiline_doc;
pub mod recursive;
pub mod simple;
pub mod simple_with_builders;
pub mod simple_with_override;
pub mod simple_with_schemas;
pub mod simple_with_schemas_impl;
pub mod nested_with_schemas_impl;
pub mod nested_with_float;

pub mod utils;
