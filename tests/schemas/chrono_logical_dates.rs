
/// Date type
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
pub struct DateLogicalType {
    #[serde(with = "serde_datelogicaltype_birthday")]
    pub birthday: chrono::NaiveDate,
    #[serde(with = "chrono::serde::ts_milliseconds_option")]
    #[serde(default = "default_datelogicaltype_meeting_time")]
    pub meeting_time: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(with = "chrono::serde::ts_microseconds")]
    #[serde(default = "default_datelogicaltype_release_datetime_micro")]
    pub release_datetime_micro: chrono::DateTime<chrono::Utc>,
    #[serde(with = "serde_datelogicaltype_event_date")]
    #[serde(default = "default_datelogicaltype_event_date")]
    pub event_date: Option<chrono::NaiveDate>,
}

/// Serde adapter for the Avro `date` logical type (days since the Unix epoch)
mod serde_datelogicaltype_birthday {
    const UNIX_EPOCH_DAY_FROM_CE: i32 = 719_163;

    pub fn serialize<S>(date: &chrono::NaiveDate, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use chrono::Datelike;
        serializer.serialize_i32(date.num_days_from_ce() - UNIX_EPOCH_DAY_FROM_CE)
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<chrono::NaiveDate, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        let days = <i32 as serde::Deserialize>::deserialize(deserializer)?;
        days.checked_add(UNIX_EPOCH_DAY_FROM_CE)
            .and_then(chrono::NaiveDate::from_num_days_from_ce_opt)
            .ok_or_else(|| serde::de::Error::custom(format!("date out of range: {days} days since the Unix epoch")))
    }
}

/// Serde adapter for the Avro `date` logical type (days since the Unix epoch)
mod serde_datelogicaltype_event_date {
    const UNIX_EPOCH_DAY_FROM_CE: i32 = 719_163;

    pub fn serialize<S>(date: &Option<chrono::NaiveDate>, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: serde::Serializer,
    {
        use chrono::Datelike;
        match date {
            Some(date) => serializer.serialize_some(&(date.num_days_from_ce() - UNIX_EPOCH_DAY_FROM_CE)),
            None => serializer.serialize_none(),
        }
    }

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Option<chrono::NaiveDate>, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        match <Option<i32> as serde::Deserialize>::deserialize(deserializer)? {
            Some(days) => days.checked_add(UNIX_EPOCH_DAY_FROM_CE)
                .and_then(chrono::NaiveDate::from_num_days_from_ce_opt)
                .map(Some)
                .ok_or_else(|| serde::de::Error::custom(format!("date out of range: {days} days since the Unix epoch"))),
            None => Ok(None),
        }
    }
}

#[inline(always)]
fn default_datelogicaltype_meeting_time() -> Option<chrono::DateTime<chrono::Utc>> { None }

#[inline(always)]
fn default_datelogicaltype_release_datetime_micro() -> chrono::DateTime<chrono::Utc> { chrono::DateTime::<chrono::Utc>::from_timestamp_micros(1570903062000000).unwrap() }

#[inline(always)]
fn default_datelogicaltype_event_date() -> Option<chrono::NaiveDate> { None }
