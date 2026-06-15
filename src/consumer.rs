use futures::StreamExt;
use rdkafka::{
    consumer::{Consumer, StreamConsumer},
    ClientConfig,
    Message,
};
use redis::AsyncCommands;

use crate::models::{AnalyticsEvent, UserCreate};

pub struct KafkaConsumer {
    consumer: StreamConsumer,
}

impl KafkaConsumer {
    pub fn new(brokers: &str, group_id: &str) -> Self {
        let consumer = ClientConfig::new()
            .set("group.id", group_id)
            .set("bootstrap.servers", brokers)
            .set("enable.auto.commit", "true")
            .set("auto.offset.reset", "earliest")
            .create()
            .expect("Failed to create consumer");

        Self { consumer }
    }

    pub async fn start(
        &self,
        topics: &[&str],
        redis: &mut redis::aio::MultiplexedConnection,
    ) -> Result<(), Box<dyn std::error::Error>> {
        self.consumer
            .subscribe(topics)
            .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;

        println!("Consumer started on topics {:?}", topics);

        let mut stream = self.consumer.stream();

        while let Some(msg) = stream.next().await {
            match msg {
                Ok(m) => {
                    if let Some(Ok(payload)) = m.payload_view::<str>() {
                        match m.topic() {
                            "user-events" => {
                                let event: UserCreate = serde_json::from_str(payload)
                                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;

                                println!("Received event: id={} name={}", event.id, event.name);

                                let key = format!("user:{}", event.id);
                                redis.set::<_, _, ()>(&key, payload).await
                                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;

                                println!("Saved to Redis: {}", key);
                            }
                            "analytics-events" => {
                                let event: AnalyticsEvent = serde_json::from_str(payload)
                                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;

                                println!("Received analytics: id={}", event.event_id);

                                let key = format!("analytics:{}", event.event_id);
                                redis.set::<_, _, ()>(&key, payload).await
                                    .map_err(|e| Box::new(e) as Box<dyn std::error::Error>)?;

                                println!("Saved to Redis: {}", key);

                                redis.expire::<_, ()>(&key, 10).await?;
                                println!("Expires to Redis: {}", key);

                            }
                            other => eprintln!("Unknown topic: {}", other),
                        }
                    }
                }
                Err(e) => eprintln!("Error: {:?}", e),
            }
        }

        Ok(())
    }
}
