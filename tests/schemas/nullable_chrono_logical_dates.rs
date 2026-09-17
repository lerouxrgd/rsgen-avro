
/// Date type
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
#[serde(default)]
pub struct DateLogicalType {
    #[serde(deserialize_with = "nullable_datelogicaltype_birthday")]
    #[serde(serialize_with = "serde_datelogicaltype_birthday::serialize")]
    pub birthday: chrono::NaiveDate,
    #[serde(with = "chrono::serde::ts_milliseconds_option")]
    pub meeting_time: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(deserialize_with = "nullable_datelogicaltype_release_datetime_micro")]
    #[serde(serialize_with = "chrono::serde::ts_microseconds::serialize")]
    pub release_datetime_micro: chrono::DateTime<chrono::Utc>,
    #[serde(with = "serde_datelogicaltype_event_date")]
    pub event_date: Option<chrono::NaiveDate>,
}

#[inline(always)]
fn nullable_datelogicaltype_birthday<'de, D>(deserializer: D) -> Result<chrono::NaiveDate, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(serde::Deserialize)]
    struct Wrapper(#[serde(with = "serde_datelogicaltype_birthday")] chrono::NaiveDate);
    let opt = Option::<Wrapper>::deserialize(deserializer)?.map(|w| w.0);
    Ok(opt.unwrap_or_else(|| default_datelogicaltype_birthday() ))
}

#[inline(always)]
fn nullable_datelogicaltype_release_datetime_micro<'de, D>(deserializer: D) -> Result<chrono::DateTime<chrono::Utc>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    use serde::Deserialize;
    #[derive(serde::Deserialize)]
    struct Wrapper(#[serde(with = "chrono::serde::ts_microseconds")] chrono::DateTime<chrono::Utc>);
    let opt = Option::<Wrapper>::deserialize(deserializer)?.map(|w| w.0);
    Ok(opt.unwrap_or_else(|| default_datelogicaltype_release_datetime_micro() ))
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
fn default_datelogicaltype_birthday() -> chrono::NaiveDate { chrono::NaiveDate::from_num_days_from_ce_opt(719_163 + 19463).unwrap() }

#[inline(always)]
fn default_datelogicaltype_meeting_time() -> Option<chrono::DateTime<chrono::Utc>> { None }

#[inline(always)]
fn default_datelogicaltype_release_datetime_micro() -> chrono::DateTime<chrono::Utc> { chrono::DateTime::<chrono::Utc>::from_timestamp_micros(1570903062000000).unwrap() }

#[inline(always)]
fn default_datelogicaltype_event_date() -> Option<chrono::NaiveDate> { None }

impl Default for DateLogicalType {
    fn default() -> DateLogicalType {
        DateLogicalType {
            birthday: default_datelogicaltype_birthday(),
            meeting_time: default_datelogicaltype_meeting_time(),
            release_datetime_micro: default_datelogicaltype_release_datetime_micro(),
            event_date: default_datelogicaltype_event_date(),
        }
    }
}
