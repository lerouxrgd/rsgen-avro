#[rustfmt::skip]
mod schemas;

#[test]
fn deser_nullable() {
    let serialized = r#"{"a":12,"b_b":null}"#;

    let val = serde_json::from_str::<schemas::nullable::Test>(serialized).unwrap();
    assert!(
        val.b_b == "na",
        "Should use schema-defined default value when null"
    );
    assert!(
        val.c.is_none(),
        "Schema-defined optional should remain optional in Rust"
    );
    assert!(
        val.a == 12,
        "Deserialized value is different from payload value"
    );
}

#[test]
fn deser_nullable_bytes() {
    let serialized = r#"{"b":null,"nb":[1,2,3]}"#;

    // See: https://www.compart.com/fr/unicode/U+00FF
    let val = serde_json::from_str::<schemas::nullable_bytes::BytesData>(serialized).unwrap();
    assert!(
        val.b == [0xC3, 0xBF],
        "Should use schema-defined default value when null"
    );
    assert!(
        val.nb == Some(vec![1, 2, 3]),
        "Deserialized value is different from payload value"
    );
}

#[test]
fn deser_nullable_chrono_logical_dates() {
    let serialized =
        r#"{"birthday":null,"meeting_time":null,"release_datetime_micro":1681601301000000}"#;

    let val =
        serde_json::from_str::<schemas::nullable_chrono_logical_dates::DateLogicalType>(serialized)
            .unwrap();
    assert!(
        val.birthday == chrono::NaiveDate::from_ymd_opt(2023, 4, 16).unwrap(),
        "Should use schema-defined default value when null"
    );
    assert!(
        val.meeting_time.is_none(),
        "Schema-defined optional should remain optional in Rust"
    );
    assert!(
        val.release_datetime_micro
            == chrono::DateTime::<chrono::Utc>::from_timestamp_micros(1681601301000000).unwrap(),
        "Deserialized value is different from payload value"
    );
}

#[test]
fn deser_nullable_chrono_logical_dates_with_optional_timestamp() {
    let serialized = r#"{"birthday":null,"meeting_time":1681601653000,"release_datetime_micro":1681601301000000}"#;

    let val =
        serde_json::from_str::<schemas::nullable_chrono_logical_dates::DateLogicalType>(serialized)
            .unwrap();
    assert_eq!(
        val.meeting_time,
        chrono::DateTime::<chrono::Utc>::from_timestamp_millis(1681601653000),
        "Optional timestamp should be deserialized from epoch millis"
    );
}

#[test]
fn deser_nullable_chrono_logical_dates_from_epoch_days() {
    let serialized = r#"{"birthday":18232,"meeting_time":null,"release_datetime_micro":null,"event_date":18232}"#;

    let val =
        serde_json::from_str::<schemas::nullable_chrono_logical_dates::DateLogicalType>(serialized)
            .unwrap();
    let date = chrono::NaiveDate::from_ymd_opt(2019, 12, 2).unwrap();
    assert_eq!(val.birthday, date, "Date should be decoded from epoch days");
    assert_eq!(
        val.event_date,
        Some(date),
        "Optional date should be decoded from epoch days"
    );
    assert_eq!(
        serde_json::to_value(&val).unwrap()["event_date"],
        18232,
        "Optional date should be encoded as epoch days"
    );
}

#[test]
fn deser_nullable_logical_dates() {
    let serialized =
        r#"{"birthday":null,"meeting_time":null,"release_datetime_micro":1681601301000000}"#;

    let val = serde_json::from_str::<schemas::nullable_logical_dates::DateLogicalType>(serialized)
        .unwrap();
    assert!(
        val.birthday == 1681601653,
        "Should use schema-defined default value when null"
    );
    assert!(
        val.meeting_time.is_none(),
        "Schema-defined optional should remain optional in Rust"
    );
    assert!(
        val.release_datetime_micro == 1681601301000000,
        "Deserialized value is different from payload value"
    );
}
