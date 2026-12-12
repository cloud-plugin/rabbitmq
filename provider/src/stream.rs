use std::path::Path;

use anyhow::{Context as _, ensure};
use futures_util::StreamExt as _;
use lapin::{
    Acker, Connection, ConnectionProperties, Consumer,
    options::{BasicAckOptions, BasicConsumeOptions, BasicQosOptions},
    types::{AMQPValue, FieldTable},
};
use prost::Message as _;
use serde::Deserialize;
use tokio::time::timeout;
use wire::queue::QueueMessage;

use super::{CALL_TIMEOUT, read_uri, valid_name};

const SEGMENT_BYTES: i64 = 16 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct StreamSettings {
    pub max_age_seconds: u32,
    pub max_length_bytes: u64,
}

impl StreamSettings {
    pub(crate) fn validate(&self) -> anyhow::Result<()> {
        ensure!(
            (60..=30 * 24 * 60 * 60).contains(&self.max_age_seconds),
            "RabbitMQ stream retention age must be between 60 seconds and 30 days"
        );
        ensure!(
            (SEGMENT_BYTES as u64..=1024 * 1024 * 1024 * 1024).contains(&self.max_length_bytes),
            "RabbitMQ stream retention size must be between 16 MiB and 1 TiB"
        );
        Ok(())
    }

    pub(crate) fn add_queue_arguments(&self, arguments: &mut FieldTable) -> anyhow::Result<()> {
        arguments.insert(
            "x-queue-type".into(),
            AMQPValue::LongString("stream".into()),
        );
        arguments.insert(
            "x-max-age".into(),
            AMQPValue::LongString(format!("{}s", self.max_age_seconds).into()),
        );
        arguments.insert(
            "x-max-length-bytes".into(),
            AMQPValue::LongLongInt(self.max_length_bytes.try_into()?),
        );
        arguments.insert(
            "x-stream-max-segment-size-bytes".into(),
            AMQPValue::LongLongInt(SEGMENT_BYTES),
        );
        Ok(())
    }
}

/// Start at the oldest retained record, at the end, or at a caller-owned checkpoint.
#[derive(Clone, Copy, Debug)]
pub enum StreamOffset {
    First,
    Next,
    At(u64),
}

/// A single authenticated AMQP stream subscription. Supply a separate read credential
/// with privileges on the selected stream. Open again at the saved offset after an error.
pub struct StreamReader {
    consumer: Consumer,
    start_at: Option<u64>,
    _connection: Connection,
}

/// RabbitMQ acknowledgements return prefetch credit. The caller persists the next
/// offset separately after committing its idempotent downstream effect.
pub struct StreamDelivery {
    pub offset: u64,
    pub message: QueueMessage,
    acker: Acker,
}

impl StreamDelivery {
    pub async fn ack(self) -> anyhow::Result<()> {
        let confirmed = timeout(CALL_TIMEOUT, self.acker.ack(BasicAckOptions::default()))
            .await
            .context("RabbitMQ stream acknowledgment timed out")??;
        ensure!(confirmed, "RabbitMQ stream acknowledgment did not apply");
        Ok(())
    }
}

impl StreamReader {
    pub async fn open(uri_file: &Path, queue: &str, offset: StreamOffset) -> anyhow::Result<Self> {
        ensure!(valid_name(queue), "invalid RabbitMQ stream name");
        let start_at = match offset {
            StreamOffset::At(value) => Some(value),
            _ => None,
        };
        let offset = match offset {
            StreamOffset::First => AMQPValue::LongString("first".into()),
            StreamOffset::Next => AMQPValue::LongString("next".into()),
            StreamOffset::At(value) => AMQPValue::LongLongInt(
                value
                    .try_into()
                    .context("RabbitMQ stream offset is too large")?,
            ),
        };
        let uri = read_uri(uri_file)?;
        timeout(CALL_TIMEOUT, async {
            let connection = Connection::connect(&uri, ConnectionProperties::default())
                .await
                .map_err(|_| anyhow::anyhow!("RabbitMQ stream connection failed"))?;
            let channel = connection.create_channel().await?;
            // One in-flight delivery per reader avoids advancing the checkpoint
            // ahead of a record that has not finished processing.
            channel.basic_qos(1, BasicQosOptions::default()).await?;
            let mut arguments = FieldTable::default();
            arguments.insert("x-stream-offset".into(), offset);
            let consumer = channel
                .basic_consume(
                    queue.into(),
                    "".into(),
                    BasicConsumeOptions::default(),
                    arguments,
                )
                .await?;
            Ok(Self {
                consumer,
                start_at,
                _connection: connection,
            })
        })
        .await
        .context("RabbitMQ stream subscription timed out")?
    }

    pub async fn next(&mut self) -> anyhow::Result<Option<StreamDelivery>> {
        let Some(delivery) = self.consumer.next().await.transpose()? else {
            return Ok(None);
        };
        let offset = match delivery
            .properties
            .headers()
            .as_ref()
            .and_then(|headers| headers.inner().get("x-stream-offset"))
        {
            Some(AMQPValue::LongLongInt(value)) => (*value).try_into().ok(),
            Some(AMQPValue::LongInt(value)) => (*value).try_into().ok(),
            Some(AMQPValue::LongUInt(value)) => Some((*value).into()),
            _ => None,
        }
        .context("missing or invalid RabbitMQ stream offset")?;
        if let Some(requested) = self.start_at {
            ensure!(
                offset == requested,
                "RabbitMQ delivered offset {offset} instead of checkpoint {requested}"
            );
            self.start_at = None;
        }
        ensure!(
            delivery.data.len() <= 256 * 1024 + 1024,
            "RabbitMQ stream envelope exceeds size cap"
        );
        let message = QueueMessage::decode(delivery.data.as_slice())?;
        ensure!(
            (1..=128).contains(&message.message_id.len())
                && (1..=128).contains(&message.topic.len())
                && (1..=256 * 1024).contains(&message.payload.len())
                && delivery
                    .properties
                    .message_id()
                    .as_ref()
                    .is_some_and(|id| id.as_str() == message.message_id),
            "invalid RabbitMQ stream envelope"
        );
        Ok(Some(StreamDelivery {
            offset,
            message,
            acker: delivery.acker,
        }))
    }
}
