use std::time::Duration;

use rdkafka::{
    producer::{FutureProducer, FutureRecord},
    ClientConfig,
};

use crate::models::UserCreate;
use crate::models::AnalyticsEvent;



pub struct KafkaProducer {
    producer: FutureProducer,
}


impl KafkaProducer {
    pub fn new(broker: &str) -> Self {
        let producer = ClientConfig::new()
            .set("bootstrap.servers", broker)
            .create()
            .expect("Producer creation failed");

        Self { producer }
    }

    pub async fn publish_user_create(
        &self, 
        topic: &str,
        event: &UserCreate,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = serde_json::to_string(event)?;

        self.producer
            .send(
                FutureRecord::to(topic)
                    .payload(&payload)
                    .key(event.id.as_bytes()), Duration::from_secs(0),
            )
            .await
            .map_err(|(e, _)| Box::new(e) as Box<dyn std::error::Error>)?;

        println!("Event published");
        Ok(())
    }

    pub async fn publish_events(
        &self,
        topic: &str,
        events: &AnalyticsEvent,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let payload = serde_json::to_string(events)?;

        self.producer
            .send(
                FutureRecord::to(topic)
                    .payload(&payload)
                    .key(events.event_id.as_bytes()), Duration::from_secs(0),
            )
            .await
            .map_err(|(e, _)| Box::new(e) as Box<dyn std::error::Error>)?;

        println!("Event published");
        
        Ok(())
    }
}