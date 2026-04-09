#[rustfmt::skip]
mod schemas;

use std::collections::HashMap;

use crate::schemas::iso_datetime::Event;
use crate::schemas::multi_valued_union_with_avro_rs_unions::Contact;

#[test]
fn iso_datetime_roundtrip() {
    use chrono::{TimeZone, Utc};

    let original = Event {
        created_at: Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 5).unwrap(),
        updated_at: Some(Utc.with_ymd_and_hms(2024, 1, 2, 3, 4, 6).unwrap()),
        history: vec![
            Utc.with_ymd_and_hms(2024, 1, 1, 0, 0, 0).unwrap(),
            Utc.with_ymd_and_hms(2024, 1, 1, 1, 0, 0).unwrap(),
        ],
        label: "open".into(),
    };

    // serde_json round-trip: confirms chrono's default RFC3339 serde impl.
    let json = serde_json::to_string(&original).unwrap();
    let decoded: Event = serde_json::from_str(&json).unwrap();
    assert_eq!(original, decoded);

    // apache_avro round-trip: the wire format for the logical type is a
    // plain `string`, and chrono reads/writes the same RFC3339 form.
    let schema =
        apache_avro::Schema::parse_str(include_str!("schemas/iso_datetime.avsc")).unwrap();
    let value = apache_avro::to_value(original.clone()).unwrap();
    let value = value.resolve(&schema).unwrap();
    let decoded: Event = apache_avro::from_value(&value).unwrap();
    assert_eq!(original, decoded);

    // Invalid datetime strings should fail deserialisation cleanly.
    let bad_json = r#"{"created_at":"not-a-date","updated_at":null,"history":[],"label":"x"}"#;
    assert!(serde_json::from_str::<Event>(bad_json).is_err());
}

#[test]
fn multi_valued_union_serde() {
    let expected = Contact {
        extra: HashMap::from_iter([
            ("bytes".into(), Some("value".as_bytes().to_vec().into())),
            ("string".into(), Some("value".to_string().into())),
            ("long".into(), Some(12.into())),
        ]),
    };

    let schema = apache_avro::Schema::parse_str(include_str!(
        "schemas/multi_valued_union_with_avro_rs_unions.avsc"
    ))
    .unwrap();

    let value = apache_avro::to_value(expected.clone()).unwrap();
    let value = value.resolve(&schema).unwrap();
    let value: Contact = apache_avro::from_value(&value).unwrap();
    assert_eq!(expected, value);
}
