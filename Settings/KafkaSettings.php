<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Settings;

use Mautic\CoreBundle\Helper\CoreParametersHelper;

final class KafkaSettings
{
    public const BROKERS = 'kafka_email_events_brokers';

    public const TOPIC = 'kafka_email_events_topic';

    public const SCHEMA_ID = 'kafka_email_events_schema_id';

    public const SECURITY_PROTOCOL = 'kafka_email_events_security_protocol';

    public const SASL_MECHANISM = 'kafka_email_events_sasl_mechanism';

    public const CA_FILE = 'kafka_email_events_ca_file';

    public const DELIVERY_TIMEOUT_MS = 'kafka_email_events_delivery_timeout_ms';

    public const SASL_USERNAME_ENV = 'KAFKA_EMAIL_EVENTS_SASL_USERNAME';

    public const SASL_PASSWORD_ENV = 'KAFKA_EMAIL_EVENTS_SASL_PASSWORD';

    /**
     * Read the Kafka settings from Mautic's configuration and the environment.
     *
     * @param CoreParametersHelper $parameters Mautic's configuration values
     */
    public function __construct(private readonly CoreParametersHelper $parameters)
    {
    }

    /**
     * Whether the relay has what it needs to write: brokers, a topic and a registered schema id.
     *
     * @return bool True when brokers, topic and schema id are all set
     */
    public function isComplete(): bool
    {
        return '' !== $this->brokers() && '' !== $this->topic() && $this->schemaId() > 0;
    }

    /**
     * Return the bootstrap brokers, comma separated host:port pairs.
     *
     * @return string Broker list, empty when not set
     */
    public function brokers(): string
    {
        return trim($this->stringValue(self::BROKERS));
    }

    /**
     * Return the topic the events are written to.
     *
     * @return string Topic name, empty when not set
     */
    public function topic(): string
    {
        return trim($this->stringValue(self::TOPIC));
    }

    /**
     * Return the schema registry id of the event schema, written in every record's header.
     *
     * @return int Schema id, 0 when not set
     */
    public function schemaId(): int
    {
        $value = $this->parameters->get(self::SCHEMA_ID);

        return is_numeric($value) ? max(0, (int) $value) : 0;
    }

    /**
     * Return librdkafka's security protocol, such as plaintext, ssl, sasl_plaintext or sasl_ssl.
     *
     * @return string Security protocol, plaintext when not set
     */
    public function securityProtocol(): string
    {
        $protocol = strtolower(trim($this->stringValue(self::SECURITY_PROTOCOL)));

        return '' === $protocol ? 'plaintext' : $protocol;
    }

    /**
     * Return the SASL mechanism, such as PLAIN or SCRAM-SHA-512.
     *
     * @return string SASL mechanism, empty when SASL is not used
     */
    public function saslMechanism(): string
    {
        return strtoupper(trim($this->stringValue(self::SASL_MECHANISM)));
    }

    /**
     * Return the path of the CA file the brokers' certificate is checked against.
     *
     * @return string Path of a PEM file, empty to use the CAs the system trusts
     */
    public function caFile(): string
    {
        return trim($this->stringValue(self::CA_FILE));
    }

    /**
     * Return how long the relay waits for Kafka to acknowledge a batch.
     *
     * @return int Milliseconds, at least 1000
     */
    public function deliveryTimeoutMs(): int
    {
        $value = $this->parameters->get(self::DELIVERY_TIMEOUT_MS, 30000);

        return max(1000, is_numeric($value) ? (int) $value : 30000);
    }

    /**
     * Return the producer's configuration by librdkafka's own names: every replica acknowledges, writes are idempotent, the CA file only when one is set, and SASL credentials only when a mechanism is set.
     *
     * @return array<string, string> Configuration names and values
     */
    public function producerConfiguration(): array
    {
        $configuration = [
            'metadata.broker.list' => $this->brokers(),
            'security.protocol'    => $this->securityProtocol(),
            'acks'                 => 'all',
            'enable.idempotence'   => 'true',
            'compression.type'     => 'lz4',
            'linger.ms'            => '20',
            'message.timeout.ms'   => (string) $this->deliveryTimeoutMs(),
        ];

        if ('' !== $this->caFile()) {
            $configuration['ssl.ca.location'] = $this->caFile();
        }

        if ('' !== $this->saslMechanism()) {
            $configuration['sasl.mechanisms'] = $this->saslMechanism();
            $configuration['sasl.username']   = $this->saslUsername();
            $configuration['sasl.password']   = $this->saslPassword();
        }

        return $configuration;
    }

    /**
     * Return the SASL user name, read only from the environment so it never sits in Mautic's configuration file.
     *
     * @return string User name, empty when not set
     */
    public function saslUsername(): string
    {
        return $this->environmentValue(self::SASL_USERNAME_ENV);
    }

    /**
     * Return the SASL password, read only from the environment so it never sits in Mautic's configuration file.
     *
     * @return string Password, empty when not set
     */
    public function saslPassword(): string
    {
        return $this->environmentValue(self::SASL_PASSWORD_ENV);
    }

    /**
     * Return a configuration value as a string.
     *
     * @param string $name Parameter name
     *
     * @return string The value, empty when it is not a scalar
     */
    private function stringValue(string $name): string
    {
        $value = $this->parameters->get($name, '');

        return is_scalar($value) ? (string) $value : '';
    }

    /**
     * Return an environment variable from the process, $_ENV or $_SERVER, the first one set.
     *
     * @param string $name Variable name
     *
     * @return string The value, empty when not set
     */
    private function environmentValue(string $name): string
    {
        foreach ([$_ENV[$name] ?? null, $_SERVER[$name] ?? null, getenv($name)] as $value) {
            if (is_string($value) && '' !== $value) {
                return $value;
            }
        }

        return '';
    }
}
