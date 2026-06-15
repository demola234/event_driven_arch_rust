mod models;
mod producer;
mod consumer;


use consumer::KafkaConsumer;
use models::UserCreate;
use producer::KafkaProducer;
use redis::Client;
use uuid::Uuid;

use crate::models::{AnalyticsEvent, AnalyticsProperties, Device, DeviceType, DurationUnit, Meta, RepaymentFrequency};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let producer = KafkaProducer::new("localhost:9092");

    let consumer = KafkaConsumer::new("localhost:9092", "event_arch_rust_v3");

    let event: UserCreate = UserCreate {
        id: Uuid::new_v4().to_string(),
        name: "John Doe".to_string(),
    };

    let analytics_event = AnalyticsEvent {
        event: "loan_request_created".to_string(),
        event_id: Uuid::new_v4().to_string(),
        properties: AnalyticsProperties {
            analytics_source: "CAS".to_string(),
            app_env: "prod".to_string(),
            application_id: "wcl-management-service-analytics-prod".to_string(),
            device: Device {
                id: "063b046a-eaca-4e91-a45c-8542044944b4".to_string(),
                device_type: DeviceType::Backend,
            },
            event_name: "loan_request_created".to_string(),
            loan_amount: 10_000_000,
            loan_duration: 24,
            loan_duration_unit: DurationUnit::Months,
            loan_purpose: "To purchase more quality goods".to_string(),
            meta: Meta {
                source_service: "wcl-management-service".to_string(),
            },
            platform: None,
            product_name: "Working Capital Loan".to_string(),
            repayment_frequency: RepaymentFrequency::Weekly,
        },
    };

    producer.publish_user_create("user-events", &event).await?;
    producer.publish_events("analytics-events", &analytics_event).await?;

    let redis_client = Client::open("redis://127.0.0.1/")?;
    let mut redis_conn = redis_client.get_multiplexed_async_connection().await?;

    consumer.start(&["user-events", "analytics-events"], &mut redis_conn).await?;

    Ok(())
}