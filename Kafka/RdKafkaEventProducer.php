<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Kafka;

use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use Psr\Log\LoggerInterface;

final class RdKafkaEventProducer implements EventProducer
{
    private ?\RdKafka\Producer $producer = null;

    private ?\RdKafka\ProducerTopic $topic = null;

    private int $failedDeliveries = 0;

    /**
     * Write records with librdkafka through the rdkafka extension, every replica acknowledging, idempotent.
     *
     * @param KafkaSettings   $settings Brokers, topic, security and timeout
     * @param LoggerInterface $logger   Logger for librdkafka's errors
     */
    public function __construct(
        private readonly KafkaSettings $settings,
        private readonly LoggerInterface $logger,
    ) {
    }

    /**
     * Write records to Kafka and return only once Kafka has acknowledged every one of them.
     *
     * @param list<KafkaRecord> $records Records to write, in order
     *
     * @return void
     *
     * @throws DeliveryFailedException When the extension is missing, or any record was not acknowledged in time
     */
    public function deliver(array $records): void
    {
        if ([] === $records) {
            return;
        }

        $producer               = $this->producer();
        $topic                  = $this->topic ??= $producer->newTopic($this->settings->topic());
        $this->failedDeliveries = 0;

        foreach ($records as $record) {
            $topic->produce(RD_KAFKA_PARTITION_UA, 0, $record->value, $record->key);
            $producer->poll(0);
        }

        $result = $producer->flush($this->settings->deliveryTimeoutMs());
        if (RD_KAFKA_RESP_ERR_NO_ERROR !== $result || $this->failedDeliveryCount() > 0) {
            throw new DeliveryFailedException(sprintf('Kafka did not acknowledge every one of %d records: %d failed, flush result %d.', count($records), $this->failedDeliveryCount(), $result));
        }
    }

    /**
     * Return how many records of the current delivery Kafka reported as failed, as counted by the delivery report callback during the flush.
     *
     * @return int Failed records
     */
    private function failedDeliveryCount(): int
    {
        return $this->failedDeliveries;
    }

    /**
     * Return the librdkafka producer, built once per process.
     *
     * @return \RdKafka\Producer The producer
     *
     * @throws DeliveryFailedException When the rdkafka extension is not loaded
     */
    private function producer(): \RdKafka\Producer
    {
        if (null !== $this->producer) {
            return $this->producer;
        }

        if (!extension_loaded('rdkafka')) {
            throw new DeliveryFailedException('The rdkafka PHP extension is not loaded.');
        }

        return $this->producer = new \RdKafka\Producer($this->configuration());
    }

    /**
     * Return librdkafka's configuration: brokers, security, all replicas acknowledging, idempotence, and the callbacks that count failed deliveries and log errors.
     *
     * @return \RdKafka\Conf Producer configuration
     */
    private function configuration(): \RdKafka\Conf
    {
        $conf = new \RdKafka\Conf();
        foreach ($this->configurationValues() as $name => $value) {
            $conf->set($name, $value);
        }

        $conf->setDrMsgCb(function (\RdKafka\Producer $kafka, \RdKafka\Message $message): void {
            if (RD_KAFKA_RESP_ERR_NO_ERROR !== $message->err) {
                ++$this->failedDeliveries;
            }
        });
        $conf->setErrorCb(function (\RdKafka\Producer $kafka, int $error, string $reason): void {
            $this->logger->error('Kafka email events: librdkafka error {error}: {reason}', ['error' => $error, 'reason' => $reason]);
        });

        return $conf;
    }

    /**
     * Return librdkafka's configuration values, with SASL credentials only when a mechanism is set.
     *
     * @return array<string, string> Configuration names and values
     */
    private function configurationValues(): array
    {
        $values = [
            'metadata.broker.list' => $this->settings->brokers(),
            'security.protocol'    => $this->settings->securityProtocol(),
            'acks'                 => 'all',
            'enable.idempotence'   => 'true',
            'compression.type'     => 'lz4',
            'linger.ms'            => '20',
            'message.timeout.ms'   => (string) $this->settings->deliveryTimeoutMs(),
        ];

        if ('' !== $this->settings->saslMechanism()) {
            $values['sasl.mechanisms'] = $this->settings->saslMechanism();
            $values['sasl.username']   = $this->settings->saslUsername();
            $values['sasl.password']   = $this->settings->saslPassword();
        }

        return $values;
    }
}
