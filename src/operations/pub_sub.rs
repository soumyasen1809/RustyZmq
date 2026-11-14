//! PUB socket sends the same Topic to all subscribers
//! The PUB - SUB pair can be compared to broadcasting.
//! The PUBlish sink sends out data which can be received by one or more SUBscribers.

use crate::{
    operations::zmq_operations::{Pub, Sub},
    zmq_error::ZmqError,
    zmq_socket::ZmqSocket,
};
use std::{
    collections::HashMap,
    sync::{Arc, atomic::AtomicUsize},
};
use tokio::sync::Mutex;

static COUNTER: AtomicUsize = AtomicUsize::new(0);
const BUFFER_CAPACITY: usize = 1024;

type Topic = String;
type SubscriberMap = HashMap<Topic, Vec<(SubscriberId, Arc<Mutex<ZmqSocket<Pub>>>)>>;

#[derive(Debug, Default, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct SubscriberId(usize);

#[derive(Debug, Default)]
pub struct ZmqPublisherSocket {
    subscribers: SubscriberMap,
}

impl ZmqPublisherSocket {
    pub fn new() -> Self {
        Self {
            ..Default::default()
        }
    }

    pub async fn add_subscriber(
        &mut self,
        mut subscriber: ZmqSocket<Pub>,
    ) -> Result<SubscriberId, ZmqError> {
        let topic = self.get_topic(&mut subscriber).await?;
        let id = COUNTER.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let subscriber_id = SubscriberId(id);
        self.subscribers
            .entry(topic)
            .or_default()
            .push((subscriber_id.clone(), Arc::new(Mutex::new(subscriber))));

        Ok(subscriber_id)
    }

    pub async fn remove_subscriber(&mut self, subscriber_id: SubscriberId) -> Result<(), ZmqError> {
        for subs in self.subscribers.values_mut() {
            if let Some(index) = subs
                .iter_mut()
                .position(|(id, _)| id.clone() == subscriber_id)
            {
                let mut buf = [0u8; BUFFER_CAPACITY];
                {
                    let mut guard = subs
                        .get_mut(index)
                        .ok_or(ZmqError::SubscriberError(format!(
                            "No subscriber found for given index {index}"
                        )))?
                        .1
                        .lock()
                        .await;
                    guard.zmq_receive(&mut buf).await?; // Receive the unsubscribe msg from `unsubscribe_topic`
                }
                subs.remove(index);
            }
        }
        Ok(())
    }

    pub async fn zmq_publish(&mut self, topic: &str, buf: &[u8]) -> Result<(), ZmqError> {
        let mut publish_handles = Vec::new();

        if let Some(subscribers) = self.subscribers.get_mut(topic) {
            let mut data: Vec<u8> = Vec::new();
            data.extend_from_slice(
                &(u32::try_from(topic.len())
                    .map_err(|e| ZmqError::ConversionError(e.to_string()))?)
                .to_be_bytes(),
            );
            data.extend_from_slice(topic.as_bytes());
            data.extend_from_slice(buf);
            tracing::debug!("[ZMQ PUBLISH]: sending data: {data:#?}");

            let data = Arc::new(data);
            for (_id, sock) in subscribers.iter_mut() {
                let sock_clone = Arc::clone(sock);
                let data_clone = Arc::clone(&data);
                let handle = tokio::spawn(async move {
                    let mut guard = sock_clone.lock().await;
                    guard.zmq_send(&data_clone).await
                });
                publish_handles.push(handle);
            }

            for h in publish_handles {
                h.await
                    .map_err(|e| ZmqError::JoinHandleError(e.to_string()))??;
            }
        }

        Ok(())
    }

    async fn get_topic(&mut self, subscriber: &mut ZmqSocket<Pub>) -> Result<String, ZmqError> {
        let mut buf = [0u8; BUFFER_CAPACITY];
        let topic_bytes = subscriber.zmq_receive(&mut buf).await?;
        if topic_bytes < 4 {
            return Err(ZmqError::ReceiveError(
                "Incomplete subscribe topic received".to_string(),
            ));
        }
        let topic_len: usize = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]])
            .try_into()
            .map_err(|e: std::num::TryFromIntError| ZmqError::ConversionError(e.to_string()))?;
        tracing::debug!("[ZMQ PUBLISH]: add subscriber topic len: {topic_len:#?}");

        let topic_end = 4 + topic_len;
        let topic = String::from_utf8_lossy(&buf[4..topic_end]).to_string();
        tracing::debug!("[ZMQ PUBLISH]: add subscriber topic: {topic:#?}");

        Ok(topic)
    }
}

#[derive(Debug)]
pub struct ZmqSubscriberSocket {
    client: ZmqSocket<Sub>,
    subscribed_topic: Option<String>,
}

impl ZmqSubscriberSocket {
    pub fn new(client: ZmqSocket<Sub>) -> Self {
        Self {
            client,
            subscribed_topic: None,
        }
    }

    pub async fn zmq_subscribe(&mut self, buf: &mut [u8]) -> Result<Option<Vec<u8>>, ZmqError> {
        if self.subscribed_topic.as_ref().is_none() {
            return Ok(None);
        };

        let received_data_bytes = self.client.zmq_receive(buf).await?;
        if received_data_bytes < 4 {
            return Err(ZmqError::ReceiveError(
                "Incomplete subscribe header received".to_string(),
            ));
        }
        let topic_len: usize = u32::from_be_bytes([buf[0], buf[1], buf[2], buf[3]])
            .try_into()
            .map_err(|e: std::num::TryFromIntError| ZmqError::ConversionError(e.to_string()))?;
        tracing::debug!("[ZMQ SUBSCRIBE]: topic len: {topic_len:#?}");

        let topic_end = 4 + topic_len;
        if received_data_bytes < topic_end {
            return Err(ZmqError::ReceiveError(
                "Incomplete subscribe payload received".to_string(),
            ));
        }
        let topic = String::from_utf8_lossy(&buf[4..topic_end]).to_string();
        tracing::debug!("[ZMQ SUBSCRIBE]: topic: {topic:#?}");

        let data = buf[topic_end..received_data_bytes].to_vec();
        tracing::debug!("[ZMQ SUBSCRIBE]: data: {data:#?}");
        Ok(Some(data))
    }

    pub async fn subscribe_topic(&mut self, topic: &str) -> Result<(), ZmqError> {
        self.subscribed_topic = Some(topic.to_string());

        let mut data: Vec<u8> = Vec::new();
        data.extend_from_slice(
            &(u32::try_from(topic.len()).map_err(|e| ZmqError::ConversionError(e.to_string()))?)
                .to_be_bytes(),
        );
        data.extend_from_slice(topic.as_bytes());
        tracing::debug!("[ZMQ PUBLISH]: sending subscribe topic data: {data:#?}");

        self.client.zmq_send(&data).await
    }

    pub async fn unsubscribe_topic(&mut self) -> Result<(), ZmqError> {
        let Some(topic) = self.subscribed_topic.as_mut() else {
            return Err(ZmqError::SendError("Subscribed to no topic".to_string()));
        };

        let mut data: Vec<u8> = Vec::new();
        data.extend_from_slice(
            &(u32::try_from(topic.len()).map_err(|e| ZmqError::ConversionError(e.to_string()))?)
                .to_be_bytes(),
        );
        data.extend_from_slice(topic.as_bytes());
        tracing::debug!("[ZMQ PUBLISH]: sending unsubscribe topic data: {data:#?}");

        self.client.zmq_send(&data).await?;

        self.subscribed_topic = None;

        Ok(())
    }
}
