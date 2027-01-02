# Kafka Email Events for Mautic

A Mautic plugin that sends Mautic's email events to Apache Kafka as Avro records, for analytics outside Mautic.

Mautic keeps all its own statistics. The plugin only copies events out.

## How it works

- Each event is taken from Mautic after Mautic has recorded it. An error in the plugin never reaches Mautic: the event is lost, and the log tells how many were lost, in at most one line a minute and one more when the request, the command or the worker ends.
- A send counts only when Mautic keeps its record. Mautic saves the record of a send first and deletes it when the send fails, so a send waits 10 to 20 seconds, or until the request, the command or the worker ends, and is then looked up, 500 sends in one query.
- Events are kept in memory and queued in batches on the plugin's own RabbitMQ queue, never on Mautic's email, hit or failed queues. A batch is queued when it is full, when its oldest event has waited the age limit, and when a request, a command or a worker ends.
- The queue holds at most 500 MB, about a million events. When it is full, new batches are rejected, logged and dropped, so a stopped relay or a stopped Kafka never slows a send.
- A relay command reads the queue and writes every event to Kafka in the Confluent wire format: a magic byte, the 4-byte schema registry id, then the Avro body. Kafka must acknowledge every event of a batch, on every replica, before the batch leaves the queue. A batch Kafka does not take stays in the queue for the next run. A message that cannot be read, or an event of more than 1 MB, is logged and left out, so it cannot block the queue.
- Delivery is at least once. Every event carries a stable id, a UUID version 5 built from its source ids, so a repeated event can be dropped downstream.
- No email address, contact name or IP address travels. A clicked link keeps only its address and its `utm_` values, and the text of a bounce or an unsubscribe is never copied.
- The plugin is off by default.

## Events

| Event | When | Properties of its own |
|---|---|---|
| `email_sent` | An email was sent to a contact. An email to a Mautic user about a contact does not count | `plan` |
| `email_opened` | Each open Mautic records. Opens of the same email by the same contact in the same second share one id | `deviceType`, as Mautic names it, such as `desktop` or `smartphone`, and `unknown` when Mautic finds none |
| `email_link_clicked` | Each click on a tracked link | `linkUrl`, `linkHost` |
| `email_bounced` | A contact became Do Not Contact for email because of a bounce | `bounceType`, `bounceSubtype`, `smtpStatus` |
| `email_marked_as_spam` | A contact became Do Not Contact for email because of a spam complaint | `complaintType` |
| `email_unsubscribed` | A contact unsubscribed with the link or the button of an email, or on a page named in the settings. Forms, imports, API calls and changes by a Mautic user do not count | `unsubscribeSource`, `unsubscribeReason` |

Every event has these properties too, `null` when Mautic does not know the value:

| Property | Value |
|---|---|
| `source` | `mautic` |
| `environment` | The environment in the settings |
| `contractVersion` | `1`, raised when a name or a key is renamed or removed, or gets another type. A new one does not raise it |
| `mauticContactId` | Contact id |
| `emailId`, `emailName`, `emailLanguage`, `emailCategory` | The email: its id, internal name, language and category alias |
| `sendType` | What sent it: `segment`, `campaign`, `api`, `form` or `other` |
| `segmentId`, `campaignId`, `campaignEventId` | The segment, or the campaign and its step |
| `statId` | Id of Mautic's record of the send |

The last three rows are always `null` for a bounce, a complaint and an unsubscribe.

## Record

| Field | Type |
|---|---|
| `eventId` | string, UUID |
| `eventName` | string |
| `eventTime` | long, milliseconds since the epoch, UTC |
| `userId` | string or null, from a contact field chosen in the settings |
| `properties` | string, one JSON object |

The schema is in `Config/email-event.avsc`. The schema registered in the registry must have the same fields, in the same order, with the same types. The message key is the user id, or `contact:` and the Mautic contact id when the contact has none.

## Settings

| Parameter | Default | What it sets |
|---|---|---|
| `kafka_email_events_enabled` | `false` | The on/off switch |
| `kafka_email_events_environment` | empty | Environment name in every event id. Nothing is collected without it |
| `kafka_email_events_batch_size` | `500` | Events per queue message |
| `kafka_email_events_batch_max_age_seconds` | `10` | Longest wait of a buffered event |
| `kafka_email_events_user_id_field` | empty | Contact field that holds the user id |
| `kafka_email_events_plan_fields` | none | The yes or no contact field of each plan, by plan name. The first field that says yes gives `plan`, and `none` means no field does |
| `kafka_email_events_unsubscribe_sources` | none | For an unsubscribe page of another plugin: the `unsubscribeSource` to use, by the start of its Do Not Contact comment. Mautic's own link is `mautic_link` |
| `kafka_email_events_unsubscribe_reasons` | none | The `unsubscribeReason` to use, by the text after that start. Any other text is `other` |
| `messenger_dsn_email_events` | empty | The RabbitMQ queue. Empty means batches go nowhere |
| `kafka_email_events_brokers` | empty | Bootstrap brokers |
| `kafka_email_events_topic` | empty | Topic |
| `kafka_email_events_schema_id` | `0` | Schema registry id of the event schema |
| `kafka_email_events_security_protocol` | `plaintext` | librdkafka security protocol |
| `kafka_email_events_sasl_mechanism` | empty | SASL mechanism, when SASL is used |
| `kafka_email_events_ca_file` | empty | Path of the CA file, in PEM, that signed the brokers' certificate. Empty means the CAs the system trusts |
| `kafka_email_events_delivery_timeout_ms` | `30000` | How long the relay waits for Kafka |

The SASL user name and password are read only from the environment variables `KAFKA_EMAIL_EVENTS_SASL_USERNAME` and `KAFKA_EMAIL_EVENTS_SASL_PASSWORD`, never from Mautic's configuration file.

## Requirements

- Mautic 7.2 or later. PHP 8.2, 8.3 or 8.4.
- RabbitMQ for the plugin's queue, with the PHP `amqp` extension.
- The PHP `rdkafka` extension where the relay command runs. A SCRAM sign-in to Kafka 4 needs librdkafka 2.6.1 or later, earlier versions fail with the right password.
- A schema registry with the event schema registered.

## License

GPL-3.0-or-later.
