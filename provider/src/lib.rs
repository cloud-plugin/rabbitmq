use std::{
    fs::File,
    io::Read as _,
    os::unix::fs::MetadataExt as _,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context as _, ensure};
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties, ExchangeKind,
    options::{
        BasicPublishOptions, ConfirmSelectOptions, ExchangeDeclareOptions, QueueBindOptions,
        QueueDeclareOptions,
    },
    types::{AMQPValue, FieldTable},
};
use prost::Message as _;
use provider::queue::{Publish, Queue};
use serde::Deserialize;
use tokio::time::timeout;
use url::{Host, Url};
use wire::queue::QueueMessage;

mod stream;
pub use stream::{StreamDelivery, StreamOffset, StreamReader, StreamSettings};

const CALL_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub uri_file: PathBuf,
    pub queue: String,
    #[serde(default)]
    pub topic_exchange: Option<TopicExchange>,
    #[serde(default)]
    pub stream: Option<StreamSettings>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TopicExchange {
    pub name: String,
    pub binding_key: String,
}

fn valid_name(name: &str) -> bool {
    (1..=128).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name.bytes().all(|byte| {
            byte.is_ascii_lowercase() || byte.is_ascii_digit() || matches!(byte, b'-' | b'_' | b'.')
        })
}

fn valid_topic(key: &str, pattern: bool) -> bool {
    (1..=128).contains(&key.len())
        && key.split('.').all(|word| {
            (pattern && matches!(word, "*" | "#"))
                || (!word.is_empty()
                    && word
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_')))
        })
}

impl Settings {
    pub fn resolve_paths(&mut self, directory: &Path) {
        self.uri_file = directory.join(&self.uri_file);
    }
}

pub struct RabbitMq {
    uri: String,
    queue: String,
    topic_exchange: Option<TopicExchange>,
    stream: Option<StreamSettings>,
    channel: Option<(Connection, Channel)>,
}

impl RabbitMq {
    pub fn open(config: Settings) -> anyhow::Result<Self> {
        ensure!(valid_name(&config.queue), "invalid RabbitMQ queue name");
        if let Some(exchange) = &config.topic_exchange {
            ensure!(
                valid_name(&exchange.name) && !exchange.name.starts_with("amq."),
                "invalid or reserved RabbitMQ topic exchange name"
            );
            ensure!(
                valid_topic(&exchange.binding_key, true),
                "invalid RabbitMQ topic binding key"
            );
        }
        if let Some(stream) = &config.stream {
            stream.validate()?;
        }
        let uri = read_uri(&config.uri_file)?;
        Ok(Self {
            uri,
            queue: config.queue,
            topic_exchange: config.topic_exchange,
            stream: config.stream,
            channel: None,
        })
    }

    async fn connect(&self) -> anyhow::Result<(Connection, Channel)> {
        let connection = Connection::connect(&self.uri, ConnectionProperties::default())
            .await
            .map_err(|_| anyhow::anyhow!("RabbitMQ connection failed"))?;
        let channel = connection.create_channel().await?;
        let mut arguments = FieldTable::default();
        match &self.stream {
            Some(stream) => stream.add_queue_arguments(&mut arguments)?,
            None => {
                arguments.insert(
                    "x-queue-type".into(),
                    AMQPValue::LongString("quorum".into()),
                );
            }
        }
        channel
            .queue_declare(
                self.queue.as_str().into(),
                QueueDeclareOptions::durable(),
                arguments,
            )
            .await?;
        if let Some(exchange) = &self.topic_exchange {
            channel
                .exchange_declare(
                    exchange.name.as_str().into(),
                    ExchangeKind::Topic,
                    ExchangeDeclareOptions {
                        durable: true,
                        ..Default::default()
                    },
                    FieldTable::default(),
                )
                .await?;
            channel
                .queue_bind(
                    self.queue.as_str().into(),
                    exchange.name.as_str().into(),
                    exchange.binding_key.as_str().into(),
                    QueueBindOptions::default(),
                    FieldTable::default(),
                )
                .await?;
        }
        channel
            .confirm_select(ConfirmSelectOptions::default())
            .await?;
        Ok((connection, channel))
    }

    async fn disconnect(&mut self) {
        if let Some((connection, _)) = self.channel.take()
            && connection.status().connected()
        {
            let _ = timeout(
                Duration::from_secs(1),
                connection.close(200, "reconnect".into()),
            )
            .await;
        }
    }

    async fn send(&mut self, message: &QueueMessage) -> anyhow::Result<()> {
        if self.channel.as_ref().is_some_and(|(connection, channel)| {
            !connection.status().connected() || !channel.status().connected()
        }) {
            self.disconnect().await;
        }
        if self.channel.is_none() {
            self.channel = Some(self.connect().await?);
        }
        let (_, channel) = self.channel.as_ref().context("missing RabbitMQ channel")?;
        let (exchange, routing_key) = match &self.topic_exchange {
            Some(exchange) => (exchange.name.as_str(), message.topic.as_str()),
            None => ("", self.queue.as_str()),
        };
        let confirmation = channel
            .basic_publish(
                exchange.into(),
                routing_key.into(),
                BasicPublishOptions {
                    mandatory: true,
                    ..Default::default()
                },
                &message.encode_to_vec(),
                BasicProperties::default()
                    .with_delivery_mode(2)
                    .with_content_type("application/x-protobuf".into())
                    .with_message_id(message.message_id.as_str().into()),
            )
            .await?
            .await?;
        ensure!(
            matches!(confirmation, Confirmation::Ack(None)),
            "RabbitMQ did not confirm delivery to the queue"
        );
        Ok(())
    }
}

fn read_uri(path: &Path) -> anyhow::Result<String> {
    let file = File::open(path).context("open RabbitMQ URI file")?;
    let metadata = file.metadata()?;
    ensure!(
        metadata.is_file()
            && metadata.uid() == rustix::process::geteuid().as_raw()
            && metadata.mode() & 0o077 == 0,
        "RabbitMQ URI file must be private and owned by the service user"
    );
    let mut uri = String::new();
    file.take(4097).read_to_string(&mut uri)?;
    ensure!(uri.len() <= 4096, "RabbitMQ URI too large");
    uri.truncate(uri.trim_end_matches(['\n', '\r']).len());
    let url = Url::parse(&uri).map_err(|_| anyhow::anyhow!("invalid RabbitMQ URI"))?;
    let local = match url.host() {
        Some(Host::Ipv4(address)) => address.is_loopback(),
        Some(Host::Ipv6(address)) => address.is_loopback(),
        Some(Host::Domain(host)) => host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|address| address.is_loopback()),
        _ => false,
    };
    ensure!(
        (url.scheme() == "amqps" || (url.scheme() == "amqp" && local))
            && url.host().is_some()
            && !url.username().is_empty()
            && url.password().is_some_and(|password| !password.is_empty())
            && url.fragment().is_none()
            && url.query().is_none(),
        "RabbitMQ URI requires credentials and AMQPS or loopback AMQP"
    );
    Ok(uri)
}

impl Queue for RabbitMq {
    fn publish<'a>(&'a mut self, message: &'a QueueMessage) -> Publish<'a> {
        Box::pin(async move {
            ensure!(
                (1..=128).contains(&message.message_id.len())
                    && (1..=128).contains(&message.topic.len())
                    && !message.payload.is_empty()
                    && message.payload.len() <= 256 * 1024,
                "invalid outbound queue message"
            );
            if self.topic_exchange.is_some() {
                ensure!(
                    valid_topic(&message.topic, false),
                    "invalid RabbitMQ topic routing key"
                );
            }
            let result = timeout(CALL_TIMEOUT, self.send(message)).await;
            if matches!(result, Ok(Ok(()))) {
                return Ok(());
            }
            // Discard the channel after a failed or ambiguous publish. Pending
            // confirms belong to that connection and cannot authorize a retry.
            self.disconnect().await;
            anyhow::bail!("RabbitMQ publish unconfirmed")
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use lapin::options::BasicGetOptions;

    #[test]
    fn topic_patterns_use_wildcards_as_whole_words_only() {
        for key in ["*", "#", "spitzli.events.*", "spitzli.#.Ready"] {
            assert!(valid_topic(key, true), "{key}");
            assert!(!valid_topic(key, false), "{key}");
        }
        assert!(valid_topic(
            "spitzli.plugin.events.v1.AppProvisioned",
            false
        ));
        for key in [
            "",
            ".prefix",
            "prefix.",
            "prefix..x",
            "prefix#",
            "prefix.a*",
            "prefix.é",
        ] {
            assert!(!valid_topic(key, true), "{key}");
        }
    }

    #[tokio::test]
    #[ignore = "requires a disposable RabbitMQ broker and SPITZLI_RABBITMQ_TEST_URI_FILE"]
    async fn routes_matching_messages_and_requires_a_routable_confirmation() -> anyhow::Result<()> {
        let uri_file = PathBuf::from(std::env::var("SPITZLI_RABBITMQ_TEST_URI_FILE")?);
        let uri = std::fs::read_to_string(&uri_file)?;
        let connection = Connection::connect(uri.trim(), ConnectionProperties::default()).await?;
        let channel = connection.create_channel().await?;
        let nonce = std::process::id();
        let topic_queue = format!("spitzli-topic-test-{nonce}");
        let mut routed = RabbitMq::open(Settings {
            uri_file: uri_file.clone(),
            queue: topic_queue.clone(),
            topic_exchange: Some(TopicExchange {
                name: format!("spitzli-exchange-test-{nonce}"),
                binding_key: "spitzli.plugin.events.v1.*".into(),
            }),
            stream: None,
        })?;
        let mut message = QueueMessage {
            message_id: "routed".into(),
            topic: "spitzli.plugin.events.v1.AppProvisioned".into(),
            payload: b"event".to_vec(),
        };
        routed.publish(&message).await?;
        let get = BasicGetOptions { no_ack: true };
        let delivered = channel
            .basic_get(topic_queue.as_str().into(), get)
            .await?
            .context("matching topic did not arrive")?;
        assert_eq!(QueueMessage::decode(delivered.data.as_slice())?, message);
        assert_eq!(delivered.routing_key.as_str(), message.topic);
        message.topic = "different.namespace".into();
        assert!(routed.publish(&message).await.is_err());
        assert!(
            channel
                .basic_get(topic_queue.as_str().into(), get)
                .await?
                .is_none()
        );
        message.topic = "spitzli.plugin.events.v1.AppProvisioned".into();
        routed.publish(&message).await?;
        assert!(
            channel
                .basic_get(topic_queue.as_str().into(), get)
                .await?
                .is_some()
        );

        let direct_queue = format!("spitzli-direct-test-{nonce}");
        let mut direct = RabbitMq::open(Settings {
            uri_file,
            queue: direct_queue.clone(),
            topic_exchange: None,
            stream: None,
        })?;
        direct.publish(&message).await?;
        let delivered = channel
            .basic_get(direct_queue.as_str().into(), get)
            .await?
            .context("default quorum queue did not receive message")?;
        assert_eq!(delivered.routing_key.as_str(), direct_queue);
        Ok(())
    }

    #[tokio::test]
    #[ignore = "requires a disposable RabbitMQ broker and SPITZLI_RABBITMQ_TEST_URI_FILE"]
    async fn stream_replays_retained_events_at_the_saved_offset() -> anyhow::Result<()> {
        let uri_file = PathBuf::from(std::env::var("SPITZLI_RABBITMQ_TEST_URI_FILE")?);
        let reader_uri = PathBuf::from(std::env::var("SPITZLI_RABBITMQ_TEST_READER_URI_FILE")?);
        let nonce = std::process::id();
        let queue = format!("spitzli-stream-test-{nonce}");
        let mut writer = RabbitMq::open(Settings {
            uri_file: uri_file.clone(),
            queue: queue.clone(),
            topic_exchange: Some(TopicExchange {
                name: format!("spitzli-stream-exchange-{nonce}"),
                binding_key: "spitzli.events.*".into(),
            }),
            stream: Some(StreamSettings {
                max_age_seconds: 3600,
                max_length_bytes: 64 * 1024 * 1024,
            }),
        })?;
        let mut message = QueueMessage {
            message_id: "first".into(),
            topic: "spitzli.events.AppProvisioned".into(),
            payload: b"one".to_vec(),
        };
        writer.publish(&message).await?;
        message.message_id = "second".into();
        message.payload = b"two".to_vec();
        writer.publish(&message).await?;

        let mut reader = StreamReader::open(&reader_uri, &queue, StreamOffset::First).await?;
        let first = timeout(CALL_TIMEOUT, reader.next())
            .await??
            .context("first retained record missing")?;
        assert_eq!(first.message.message_id, "first");
        let checkpoint = first.offset + 1;
        first.ack().await?;
        drop(reader);

        let mut reopened =
            StreamReader::open(&reader_uri, &queue, StreamOffset::At(checkpoint)).await?;
        let second = timeout(CALL_TIMEOUT, reopened.next())
            .await??
            .context("checkpointed record missing")?;
        assert_eq!(second.offset, checkpoint);
        assert_eq!(second.message, message);
        second.ack().await?;

        let mut replay = StreamReader::open(&reader_uri, &queue, StreamOffset::First).await?;
        let original = timeout(CALL_TIMEOUT, replay.next())
            .await??
            .context("acked stream record was not retained")?;
        assert_eq!(original.message.message_id, "first");
        original.ack().await?;

        let mut tail = StreamReader::open(&reader_uri, &queue, StreamOffset::Next).await?;
        message.message_id = "third".into();
        writer.publish(&message).await?;
        let newest = timeout(CALL_TIMEOUT, tail.next())
            .await??
            .context("new record missing from stream tail")?;
        assert_eq!(newest.message.message_id, "third");
        newest.ack().await?;
        Ok(())
    }
}
