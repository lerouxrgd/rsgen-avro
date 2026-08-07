use rsgen_avro::{Generator, Source};
use std::fs;

fn main() {
    let schemas = [
        (
            "union",
            r#"{
                "type": "record",
                "name": "Container",
                "namespace": "app",
                "fields": [
                    {"name": "payload", "type": [
                        {"type": "record", "name": "Success", "namespace": "evt", "fields": [{"name": "data", "type": "string"}]},
                        {"type": "record", "name": "Failure", "namespace": "evt", "fields": [{"name": "error", "type": "string"}]}
                    ]}
                ]
            }"#,
        ),
        (
            "deep",
            r#"{
                "type": "record",
                "name": "OuterRecord",
                "namespace": "com.vehicle",
                "fields": [
                    {"name": "vehicleType", "type": {"type": "enum", "name": "VehicleType", "namespace": "common.types", "symbols": ["CAR", "TRUCK", "BIKE"]}},
                    {"name": "child", "type": {"type": "record", "name": "Child", "namespace": "com.vehicle.sub", "fields": [{"name": "parent", "type": "com.vehicle.OuterRecord"}]}}
                ]
            }"#,
        ),
    ];
    for (name, schema) in schemas {
        let src = Source::SchemaStr(schema);
        let mut buf = vec![];
        Generator::builder()
            .use_namespace_modules(true)
            .build()
            .unwrap()
            .generate(&src, &mut buf)
            .unwrap();
        let code = String::from_utf8(buf).unwrap();
        let path = format!("/tmp/gen_{name}.rs");
        fs::write(&path, &code).unwrap();
        println!("=== {name} ===");
        println!("{code}");
        println!("=== end {name} ===");
    }
}
