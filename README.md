# RabbitMQ plugin event queue

![Plugin icon](assets/icon.svg)

> RabbitMQ is an optional event publisher for the Greenfield distribution. The release packages the provider source for Core composition.

`rabbitmq` is a built-in queue provider selected from the deployment YAML.
It publishes committed Core events from PostgreSQL to a durable RabbitMQ
quorum queue. The first event is `spitzli.plugin.events.v1.AppProvisioned`,
emitted when the app is provisioned successfully for the first time. The existing job queues keep
their own workers and persistence.

Set the queue connection in the relay YAML. Enable Core event capture
installation-wide with the managed `plugin_events` setting.

```yaml
plugin_events: true
event_queue:
  backend: rabbitmq
  queue: spitzli-plugin-events
  uri_file: /run/secrets/rabbitmq-amqp-uri
```

To route by the event topic, add a named durable topic exchange and a queue
binding under `event_queue`:

```yaml
  topic_exchange:
    name: spitzli-events
    binding_key: 'spitzli.plugin.events.v1.#'
```

The relay publishes with the event envelope's topic as its routing key. Its
own quorum queue is bound with the configured pattern. The RabbitMQ account
needs configure permissions for the exchange and queue, write access to the
exchange, and the permissions required to bind the queue. Use a dedicated
vhost and grant consumers only their queue permissions. A mandatory publish
returned by RabbitMQ is retried as unconfirmed by Core. If you change routing
patterns, remove obsolete bindings through RabbitMQ and verify the resulting
topology. Omitting `topic_exchange` keeps direct quorum-queue delivery.

For replay, configure a new queue name and select bounded RabbitMQ stream
retention:

```yaml
  stream:
    max_age_seconds: 3600
    max_length_bytes: 1073741824
```

The relay declares a durable stream with 16 MiB segments and confirms
publication before removing the outbox entry. Retention is applied at
segment boundaries by RabbitMQ. Keep a distinct stream name from existing
quorum queues. Topic bindings can be enabled for either storage mode.

The Rust `StreamReader` uses a separate URI file for a read-only broker user.
Use `StreamOffset::First` for the oldest retained record, `Next` for the live
tail, or `At(offset)` to resume. Acknowledge after the downstream effect
commits. Acknowledgments return broker credit and leave the record in the
stream. Persist the next expected offset and deduplicate by the event ID at
the consumer. Resume opens a fresh subscription and reports a stale or
out-of-range checkpoint if RabbitMQ clamps the requested starting offset.

Import the YAML through `config-import` with `CLOUD_CONFIG_DSN`, or set
`plugin_events` through the operator configuration API. Start the relay and
qualify consumers before enabling capture. All provisioning workers consult
the same committed setting.

Use a dedicated RabbitMQ vhost and account. The file contains a single
`amqps://` URI with a username, password and vhost. Use mode `0600` and
relay-user ownership. Loopback AMQP is supported for local development.
The broker account needs permission to declare the configured queue and
publish to it. Consumers use separately scoped read credentials.

After migrating the database, provision a dedicated NOLOGIN role and grant
its membership to the relay login. Set the relay login DSN through
`CLOUD_EVENT_RELAY_DSN`.

```sql
CREATE ROLE spitzli_event_relay NOLOGIN;
GRANT USAGE ON SCHEMA public TO spitzli_event_relay;
GRANT SELECT ON cloud_schema TO spitzli_event_relay;
GRANT SELECT, DELETE ON plugin_event_outbox TO spitzli_event_relay;
GRANT UPDATE (attempt, available_at) ON plugin_event_outbox TO spitzli_event_relay;
```

```sh
server --config /etc/spitzli/cloud.yaml plugin-event-relay
```

The relay leases rows with `SKIP LOCKED`, confirms publication, and removes
the fenced row only after a routable publisher confirmation. It retries
failed or ambiguous publications with capped backoff. Set the managed `plugin_events` setting to false before retiring the broker.
Drain or retain the pending rows until delivery is confirmed. Broker
confirmation does not certify that a subscriber applied its own effect.
Consumers deduplicate the stable message ID. The AMQP body is a protobuf
`spitzli.provider.queue.v1.QueueMessage` with a
`spitzli.plugin.events.v1.Event` payload.

`just test-rabbitmq` tests the real adapter with disposable PostgreSQL,
Core, and RabbitMQ. It provisions an app while the broker is unavailable,
then starts RabbitMQ and decodes the event from the quorum queue.
