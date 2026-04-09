
/// Event with iso_datetime fields
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
pub struct Event {
    pub created_at: chrono::DateTime<chrono::Utc>,
    #[serde(default = "default_event_updated_at")]
    pub updated_at: Option<chrono::DateTime<chrono::Utc>>,
    #[serde(default = "default_event_history")]
    pub history: Vec<chrono::DateTime<chrono::Utc>>,
    pub label: String,
}

#[inline(always)]
fn default_event_updated_at() -> Option<chrono::DateTime<chrono::Utc>> { None }

#[inline(always)]
fn default_event_history() -> Vec<chrono::DateTime<chrono::Utc>> { vec![] }
