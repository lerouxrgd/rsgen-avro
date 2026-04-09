
/// Event with iso_datetime fields
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
pub struct Event {
    pub created_at: String,
    #[serde(default = "default_event_updated_at")]
    pub updated_at: Option<String>,
    #[serde(default = "default_event_history")]
    pub history: Vec<String>,
    pub label: String,
}

#[inline(always)]
fn default_event_updated_at() -> Option<String> { None }

#[inline(always)]
fn default_event_history() -> Vec<String> { vec![] }
