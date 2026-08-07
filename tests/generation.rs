#[rustfmt::skip]
mod schemas;

use apache_avro::schema::Name;
use pretty_assertions::assert_eq;
use rsgen_avro::{Error, FieldOverride, Generator, ImplementAvroSchema, Result, Source};

fn validate_generation(file_name: &str, g: Generator) {
    let buf = generate(file_name, g).unwrap();

    let generated = String::from_utf8(buf).unwrap();
    let expected = std::fs::read_to_string(format!("tests/schemas/{file_name}.rs")).unwrap();
    validate(expected, generated)
}

fn generate(file_name: &str, g: Generator) -> Result<Vec<u8>> {
    let schema = format!("tests/schemas/{file_name}.avsc");
    let src = Source::GlobPattern(&schema);
    let mut buf = vec![];
    g.generate(&src, &mut buf)?;

    Ok(buf)
}

fn validate(expected: String, generated: String) {
    assert_eq!(
        expected, generated,
        "\n\n>>>>>>>>>>>>>>>>> Expected: \n{}\n>>>>>>>>>>>>>>>>> But generated: \n{}",
        expected, generated
    );
}

#[test]
fn gen_simple() {
    validate_generation("simple", Generator::new().unwrap());
}

#[test]
fn gen_simple_with_builder() {
    validate_generation(
        "simple_with_builders",
        Generator::builder().derive_builders(true).build().unwrap(),
    );
}

#[test]
fn gen_simple_with_schema() {
    validate_generation(
        "simple_with_schemas",
        Generator::builder()
            .implement_avro_schema(ImplementAvroSchema::Derive)
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_simple_with_schema_impl() {
    validate_generation(
        "simple_with_schemas_impl",
        Generator::builder()
            .implement_avro_schema(ImplementAvroSchema::CopyBuildSchema)
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_simple_with_field_override() {
    validate_generation(
        "simple_with_override",
        Generator::builder()
            .override_field(FieldOverride {
                schema: Name {
                    name: "test_override".to_string(),
                    namespace: None,
                },
                field: "ip_addr".to_string(),
                docstring: Some("The IP-address associated with this Avro".to_string()),
                type_name: Some("std::net::IpAddr".to_string()),
                implements_eq: Some(true),
                serde_with: Some("super::utils::ip_addr_serde".to_string()),
                default: None,
            })
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_simple_with_field_override_no_eq() {
    validate_generation(
        "simple_with_override_no_eq",
        Generator::builder()
            .override_field(FieldOverride {
                schema: Name {
                    name: "test_override_no_eq".to_string(),
                    namespace: None,
                },
                field: "a".to_string(),
                docstring: None,
                type_name: Some("f64".to_string()),
                implements_eq: Some(false),
                serde_with: None,
                default: Some("42.0".to_string()),
            })
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_nested_with_schema_impl() {
    let schemas = "tests/schemas/multi_valued_union_nested_*.avsc";
    let src = Source::GlobPattern(schemas);
    let mut buf = vec![];
    Generator::builder()
        .implement_avro_schema(ImplementAvroSchema::CopyBuildSchema)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let generated = String::from_utf8(buf).unwrap();
    let expected = std::fs::read_to_string("tests/schemas/nested_with_schemas_impl.rs").unwrap();
    validate(expected, generated)
}

#[test]
fn gen_complex() {
    validate_generation("complex", Generator::new().unwrap());
}

#[test]
fn gen_optional_array() {
    validate_generation("optional_array", Generator::new().unwrap());
}

#[test]
fn gen_optional_arrays() {
    validate_generation("optional_arrays", Generator::new().unwrap());
}

#[test]
fn gen_array_3d() {
    validate_generation("array_3d", Generator::new().unwrap());
}

#[test]
fn gen_mono_valued_union() {
    validate_generation("mono_valued_union", Generator::new().unwrap());
}

#[test]
fn gen_multi_valued_union() {
    validate_generation("multi_valued_union", Generator::new().unwrap());
}

#[test]
fn gen_multi_valued_union_map() {
    validate_generation("multi_valued_union_map", Generator::new().unwrap());
}

#[test]
fn gen_multi_valued_union_nested() {
    let schemas = "tests/schemas/multi_valued_union_nested_*.avsc";
    let src = Source::GlobPattern(schemas);
    let mut buf = vec![];
    Generator::new().unwrap().generate(&src, &mut buf).unwrap();
    let generated = String::from_utf8(buf).unwrap();
    let expected = std::fs::read_to_string("tests/schemas/multi_valued_union_nested.rs").unwrap();
    validate(expected, generated)
}

#[test]
fn gen_multi_valued_union_records() {
    validate_generation("multi_valued_union_records", Generator::new().unwrap());
}

#[test]
fn gen_multi_valued_union_with_avro_rs_unions() {
    validate_generation(
        "multi_valued_union_with_avro_rs_unions",
        Generator::builder()
            .use_avro_rs_unions(true)
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_nullable() {
    validate_generation(
        "nullable",
        Generator::builder().nullable(true).build().unwrap(),
    );
}

#[test]
fn gen_nullable_bytes() {
    validate_generation(
        "nullable_bytes",
        Generator::builder().nullable(true).build().unwrap(),
    );
}

#[test]
fn gen_nullable_logical_dates() {
    validate_generation(
        "nullable_logical_dates",
        Generator::builder().nullable(true).build().unwrap(),
    );
}

#[test]
fn gen_nullable_chrono_logical_dates() {
    validate_generation(
        "nullable_chrono_logical_dates",
        Generator::builder()
            .nullable(true)
            .use_chrono_dates(true)
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_decimals() {
    validate_generation("decimals", Generator::builder().build().unwrap());
}

#[test]
fn gen_logical_dates() {
    validate_generation("logical_dates", Generator::builder().build().unwrap());
}

#[test]
fn gen_chrono_logical_dates() {
    validate_generation(
        "chrono_logical_dates",
        Generator::builder().use_chrono_dates(true).build().unwrap(),
    );
}

#[test]
fn gen_record() {
    validate_generation("record", Generator::new().unwrap());
}

#[test]
fn gen_record_default() {
    validate_generation("record_default", Generator::new().unwrap());
}

#[test]
fn gen_record_multiline_doc() {
    validate_generation("record_multiline_doc", Generator::new().unwrap());
}

#[test]
fn gen_nested_record_default() {
    validate_generation("nested_record_default", Generator::new().unwrap());
}

#[test]
fn gen_nested_record_partial_default() {
    validate_generation("nested_record_partial_default", Generator::new().unwrap());
}

#[test]
fn gen_map_default() {
    validate_generation("map_default", Generator::new().unwrap());
}

#[test]
fn gen_map_multiple_def() {
    validate_generation("map_multiple_def", Generator::new().unwrap());
}

#[test]
fn gen_enums() {
    validate_generation("enums", Generator::new().unwrap());
}

#[test]
fn gen_enums_casing() {
    validate_generation("enums_casing", Generator::new().unwrap());
}

#[test]
fn gen_enums_multiline_doc() {
    validate_generation("enums_multiline_doc", Generator::new().unwrap());
}

#[test]
fn gen_fixed() {
    validate_generation("fixed", Generator::new().unwrap());
}

#[test]
fn gen_nested_with_float() {
    validate_generation("nested_with_float", Generator::new().unwrap());
}

#[test]
fn gen_recursive() {
    validate_generation("recursive", Generator::new().unwrap());
}

#[test]
fn gen_interop() {
    validate_generation("interop", Generator::new().unwrap());
}

#[test]
fn gen_one_extra_derives() {
    validate_generation(
        "one_extra_derive",
        Generator::builder()
            .extra_derives(vec!["std::fmt::Display".to_string()])
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_two_extra_derives() {
    validate_generation(
        "two_extra_derives",
        Generator::builder()
            .extra_derives(vec![
                "std::fmt::Display".to_string(),
                "std::string::ToString".to_string(),
            ])
            .build()
            .unwrap(),
    );
}

#[test]
fn gen_cross_namespace_enum() {
    let schema = r#"{
        "type": "record",
        "name": "OuterRecord",
        "namespace": "com.vehicle",
        "fields": [
            {"name": "vehicleType", "type": {"type": "enum", "name": "VehicleType", "namespace": "common.types", "symbols": ["CAR", "TRUCK", "BIKE"]}},
            {"name": "description", "type": "string"}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("common::types::VehicleType"),
        "Expected namespace-qualified path 'common::types::VehicleType' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_record_field() {
    let schema = r#"{
        "type": "record",
        "name": "Parent",
        "namespace": "a.b",
        "fields": [
            {"name": "child", "type": {"type": "record", "name": "Child", "namespace": "x.y", "fields": [{"name": "id", "type": "long"}]}}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("pub child: super::super::x::y::Child"),
        "Expected namespace-qualified path 'super::super::x::y::Child' but generated: {}",
        code
    );
    assert!(
        code.contains(
            "#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]"
        ),
        "Expected derive macros but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_array_of_record() {
    let schema = r#"{
        "type": "record",
        "name": "Container",
        "namespace": "app",
        "fields": [
            {"name": "items", "type": {"type": "array", "items": {"type": "record", "name": "Item", "namespace": "shared", "fields": [{"name": "val", "type": "string"}]}}}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("shared::Item"),
        "Expected namespace-qualified path 'shared::Item' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_union_with_records() {
    let schema = r#"{
        "type": "record",
        "name": "Container",
        "namespace": "app",
        "fields": [
            {"name": "payload", "type": [
                {"type": "record", "name": "Success", "namespace": "evt", "fields": [{"name": "data", "type": "string"}]},
                {"type": "record", "name": "Failure", "namespace": "evt", "fields": [{"name": "error", "type": "string"}]}
            ]}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("evt::Success"),
        "Expected namespace-qualified path 'evt::Success' but generated: {}",
        code
    );
    assert!(
        code.contains("evt::Failure"),
        "Expected namespace-qualified path 'evt::Failure' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_union_with_enum() {
    let schema = r#"{
        "type": "record",
        "name": "Container",
        "namespace": "app",
        "fields": [
            {"name": "status", "type": [
                "null",
                {"type": "enum", "name": "Status", "namespace": "types", "symbols": ["OK", "ERR"]}
            ]}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("types::Status"),
        "Expected namespace-qualified path 'types::Status' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_union_with_mixed_variant_namespaces() {
    let schema = r#"{
        "type": "record",
        "name": "Container",
        "namespace": "app",
        "fields": [
            {"name": "payload", "type": [
                {"type": "record", "name": "Success", "namespace": "evt", "fields": [{"name": "data", "type": "string"}]},
                {"type": "record", "name": "Failure", "namespace": "other", "fields": [{"name": "error", "type": "string"}]}
            ]}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("evt::Success"),
        "Expected namespace-qualified path 'evt::Success' but generated: {}",
        code
    );
    assert!(
        code.contains("other::Failure"),
        "Expected namespace-qualified path 'other::Failure' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_union_with_same_ns_variants_in_multi_ns_schema() {
    let schema = r#"{
        "type": "record",
        "name": "Container",
        "namespace": "app",
        "fields": [
            {"name": "payload", "type": [
                {"type": "record", "name": "Success", "namespace": "app", "fields": [{"name": "data", "type": "string"}]},
                {"type": "record", "name": "Failure", "namespace": "app", "fields": [{"name": "error", "type": "string"}]}
            ]},
            {"name": "other", "type": {"type": "record", "name": "Other", "namespace": "evt", "fields": [{"name": "id", "type": "long"}]}}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("Success(Success)"),
        "Expected same-namespace union variants to stay unqualified but generated: {}",
        code
    );
    assert!(
        code.contains("Failure(Failure)"),
        "Expected same-namespace union variants to stay unqualified but generated: {}",
        code
    );
    assert!(
        code.contains("evt::Other"),
        "Expected namespace-qualified path 'evt::Other' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_nullable_multi_variant_union() {
    let schema = r#"{
        "type": "record",
        "name": "Container",
        "namespace": "app",
        "fields": [
            {"name": "payload", "type": [
                "null",
                {"type": "record", "name": "Success", "namespace": "evt", "fields": [{"name": "data", "type": "string"}]},
                {"type": "record", "name": "Failure", "namespace": "evt", "fields": [{"name": "error", "type": "string"}]}
            ]}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("evt::Success"),
        "Expected namespace-qualified path 'evt::Success' but generated: {}",
        code
    );
    assert!(
        code.contains("evt::Failure"),
        "Expected namespace-qualified path 'evt::Failure' but generated: {}",
        code
    );
}

#[test]
fn gen_cross_namespace_default_ns_record_references_namespaced_type() {
    let schema = r#"{
        "type": "record",
        "name": "RootRecord",
        "fields": [
            {"name": "status", "type": {"type": "enum", "name": "Status", "namespace": "types", "symbols": ["OK", "ERR"]}}
        ]
    }"#;
    let src = Source::SchemaStr(schema);
    let mut buf = vec![];
    Generator::builder()
        .use_namespace_modules(true)
        .build()
        .unwrap()
        .generate(&src, &mut buf)
        .unwrap();
    let code = String::from_utf8(buf).unwrap();
    assert!(
        code.contains("types::Status"),
        "Expected namespace-qualified path 'types::Status' but generated: {}",
        code
    );
}

#[test]
fn gen_invalid_schema_file_should_err() {
    let error = generate("no/schema/is/found*.avsc", Generator::new().unwrap()).unwrap_err();

    assert!(matches!(error, Error::GlobPattern(..)));
}
