use std::{
    fs::File,
    io::Read as _,
    os::unix::fs::MetadataExt as _,
    path::{Path, PathBuf},
    time::Duration,
};

use anyhow::{Context as _, ensure};
use lapin::{
    BasicProperties, Channel, Confirmation, Connection, ConnectionProperties,
    options::{BasicPublishOptions, ConfirmSelectOptions, QueueDeclareOptions},
    types::{AMQPValue, FieldTable},
};
use prost::Message as _;
use provider::queue::{Publish, Queue};
use serde::Deserialize;
use tokio::time::timeout;
use url::{Host, Url};
use wire::queue::QueueMessage;

const CALL_TIMEOUT: Duration = Duration::from_secs(8);

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Settings {
    pub uri_file: PathBuf,
    pub queue: String,
}

impl Settings {
    pub fn resolve_paths(&mut self, directory: &Path) {
        self.uri_file = directory.join(&self.uri_file);
    }
}

pub struct RabbitMq {
    uri: String,
    queue: String,
    channel: Option<(Connection, Channel)>,
}

impl RabbitMq {
    pub fn open(config: Settings) -> anyhow::Result<Self> {
        ensure!(
            (1..=128).contains(&config.queue.len())
                && config
                    .queue
                    .bytes()
                    .next()
                    .is_some_and(|byte| byte.is_ascii_alphanumeric())
                && config.queue.bytes().all(|byte| byte.is_ascii_lowercase()
                    || byte.is_ascii_digit()
                    || matches!(byte, b'-' | b'_' | b'.')),
            "invalid RabbitMQ queue name"
        );
        let file = File::open(&config.uri_file).context("open RabbitMQ URI file")?;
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
        Ok(Self {
            uri,
            queue: config.queue,
            channel: None,
        })
    }

    async fn connect(&self) -> anyhow::Result<(Connection, Channel)> {
        let connection = Connection::connect(&self.uri, ConnectionProperties::default())
            .await
            .map_err(|_| anyhow::anyhow!("RabbitMQ connection failed"))?;
        let channel = connection.create_channel().await?;
        let mut arguments = FieldTable::default();
        arguments.insert(
            "x-queue-type".into(),
            AMQPValue::LongString("quorum".into()),
        );
        channel
            .queue_declare(
                self.queue.as_str().into(),
                QueueDeclareOptions::durable(),
                arguments,
            )
            .await?;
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
        let confirmation = channel
            .basic_publish(
                "".into(),
                self.queue.as_str().into(),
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
