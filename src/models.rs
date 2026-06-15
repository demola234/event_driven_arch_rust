use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize)]
pub struct UserCreate {
    pub id: String,
    pub name: String,
}


#[derive(Serialize, Deserialize, Debug)]
pub struct AnalyticsEvent {
    pub event_id: String,
    pub event: String,
    pub properties: AnalyticsProperties,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct AnalyticsProperties {
    pub analytics_source: String,
    pub app_env: String,
    pub application_id: String,
    pub device: Device,
    pub event_name: String,

    pub loan_amount: i64,
    pub loan_duration: i64,
    pub loan_duration_unit: DurationUnit,

    pub loan_purpose: String,
    pub meta: Meta,

    pub platform: Option<String>,
    pub product_name: String,
    pub repayment_frequency: RepaymentFrequency,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Device {
    pub id: String,
    pub device_type: DeviceType,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum DeviceType {
    Backend,
    Mobile,
    Web,
}

#[derive(Serialize, Deserialize, Debug)]
pub struct Meta {
    pub source_service: String,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum DurationUnit {
    Weeks,
    Months,
}

#[derive(Serialize, Deserialize, Debug)]
pub enum RepaymentFrequency {
    Weekly,
    Biweekly,
    Monthly,
}