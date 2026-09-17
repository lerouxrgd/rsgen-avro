#[rustfmt::skip]
mod schemas;

use std::collections::HashMap;

use crate::schemas::multi_valued_union_with_avro_rs_unions::Contact;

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

#[test]
fn chrono_logical_date_avro_roundtrip() {
    use crate::schemas::chrono_logical_dates::DateLogicalType;
    use apache_avro::types::Value;

    let schema =
        apache_avro::Schema::parse_str(include_str!("schemas/chrono_logical_dates.avsc")).unwrap();
    let date = chrono::NaiveDate::from_ymd_opt(2019, 12, 2).unwrap();

    let decoded: DateLogicalType = apache_avro::from_value(&Value::Record(vec![
        ("birthday".into(), Value::Date(18_232)),
        (
            "meeting_time".into(),
            Value::Union(0, Box::new(Value::Null)),
        ),
        ("release_datetime_micro".into(), Value::TimestampMicros(0)),
        (
            "event_date".into(),
            Value::Union(1, Box::new(Value::Date(18_232))),
        ),
    ]))
    .unwrap();
    assert_eq!(decoded.birthday, date);
    assert_eq!(decoded.event_date, Some(date));

    for event_date in [Some(date), None] {
        let expected = DateLogicalType {
            event_date,
            ..decoded.clone()
        };
        let value = apache_avro::to_value(expected.clone()).unwrap();
        let value = value.resolve(&schema).unwrap();
        let value: DateLogicalType = apache_avro::from_value(&value).unwrap();
        assert_eq!(expected, value);
    }
}
