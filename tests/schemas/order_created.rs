
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
pub struct Customer {
    /// Customer full name
    pub name: String,
    /// Customer email address
    #[serde(default = "default_customer_email")]
    pub email: Option<String>,
}

#[inline(always)]
fn default_customer_email() -> Option<String> { None }

#[derive(Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Clone, Copy, serde::Deserialize, serde::Serialize)]
pub enum OrderStatus {
    #[serde(rename = "PENDING")]
    Pending,
    #[serde(rename = "CONFIRMED")]
    Confirmed,
    #[serde(rename = "CANCELLED")]
    Cancelled,
}

/// An order has been placed
#[derive(Debug, PartialEq, Eq, Clone, serde::Deserialize, serde::Serialize)]
pub struct OrderCreated {
    /// Order ID
    pub order_id: apache_avro::Uuid,
    /// Date and time the order was placed
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// Requested delivery date and time
    pub scheduled_at: chrono::DateTime<chrono::Utc>,
    /// Customer who placed the order
    pub customer: Customer,
    /// Current order status
    pub status: OrderStatus,
    /// Optional coupon code applied to the order
    #[serde(default = "default_ordercreated_coupon_code")]
    pub coupon_code: Option<String>,
}

#[inline(always)]
fn default_ordercreated_coupon_code() -> Option<String> { None }
