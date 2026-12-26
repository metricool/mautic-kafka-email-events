<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Kafka;

use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;

final class RdKafkaEventProducer implements EventProducer
{
    private ?\RdKafka\Producer $producer = null;

    private ?\RdKafka\ProducerTopic $topic = null;

    private ?int $firstDeliveryError = null;

    /**
     * Write records with librdkafka through the rdkafka extension, every replica acknowledging, idempotent.
     *
     * @param KafkaSettings $settings   Brokers, topic, security and timeout
     * @param FailureLog    $failureLog Log for librdkafka's errors and records left out
     */
    public function __construct(
        private readonly KafkaSettings $settings,
        private readonly FailureLog $failureLog,
    ) {
    }

    /**
     * Write records to Kafka and return only once Kafka has acknowledged every one of them. A record too large to ever be written is logged and left out.
     *
     * @param list<KafkaRecord> $records Records to write, in order
     *
     * @return int Number of records Kafka acknowledged
     *
     * @throws DeliveryFailedException When the extension is missing, a setting is wrong, or any other record was not acknowledged in time
     */
    public function deliver(array $records): int
    {
        if ([] === $records) {
            return 0;
        }

        $this->firstDeliveryError = null;
        $queuedCount              = 0;

        try {
            $producer = $this->producer();
            $topic    = $this->topic ??= $producer->newTopic($this->settings->topic());
            foreach ($records as $record) {
                $queuedCount += $this->queueRecord($topic, $record) ? 1 : 0;
                $producer->poll(0);
            }

            $flushError = $producer->flush($this->settings->deliveryTimeoutMs());
        } catch (\RdKafka\Exception $exception) {
            throw new DeliveryFailedException('librdkafka failed: '.$exception->getMessage(), 0, $exception);
        }

        $error = $this->firstDeliveryError() ?? $flushError;
        if (RD_KAFKA_RESP_ERR_NO_ERROR !== $error) {
            throw new DeliveryFailedException(sprintf('Kafka did not acknowledge every one of %d records: %s.', $queuedCount, rd_kafka_err2str($error)));
        }

        return $queuedCount;
    }

    /**
     * Give librdkafka one record to write, or log it and leave it out when it is larger than librdkafka ever sends.
     *
     * @param \RdKafka\ProducerTopic $topic  Topic to write to
     * @param KafkaRecord            $record Record to write
     *
     * @return bool True when librdkafka took the record, false when it is left out
     *
     * @throws \RdKafka\Exception When librdkafka does not take the record for any other reason
     */
    private function queueRecord(\RdKafka\ProducerTopic $topic, KafkaRecord $record): bool
    {
        try {
            $topic->produce(RD_KAFKA_PARTITION_UA, 0, $record->value, $record->key);
        } catch (\RdKafka\Exception $exception) {
            if (RD_KAFKA_RESP_ERR_MSG_SIZE_TOO_LARGE !== $exception->getCode()) {
                throw $exception;
            }

            $this->failureLog->write('Kafka email events: a record of {size} bytes with key {key} is too large and was left out.', ['size' => strlen($record->value), 'key' => $record->key]);

            return false;
        }

        return true;
    }

    /**
     * Return the first error Kafka reported for a record of the current delivery, as kept by the delivery report callback.
     *
     * @return int|null librdkafka error code, null when every report so far is good
     */
    private function firstDeliveryError(): ?int
    {
        return $this->firstDeliveryError;
    }

    /**
     * Return the librdkafka producer, built once per process.
     *
     * @return \RdKafka\Producer The producer
     *
     * @throws DeliveryFailedException When the rdkafka extension is not loaded
     * @throws \RdKafka\Exception      When librdkafka does not accept a setting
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
     * Return librdkafka's configuration: the producer's settings, and the callbacks that keep the first delivery error and log librdkafka's own errors.
     *
     * @return \RdKafka\Conf Producer configuration
     *
     * @throws \RdKafka\Exception When librdkafka does not accept a setting
     */
    private function configuration(): \RdKafka\Conf
    {
        $conf = new \RdKafka\Conf();
        foreach ($this->settings->producerConfiguration() as $name => $value) {
            $conf->set($name, $value);
        }

        $conf->setDrMsgCb(function (\RdKafka\Producer $kafka, \RdKafka\Message $message): void {
            if (RD_KAFKA_RESP_ERR_NO_ERROR !== $message->err) {
                $this->firstDeliveryError ??= $message->err;
            }
        });
        $conf->setErrorCb(function (\RdKafka\Producer $kafka, int $error, string $reason): void {
            $this->failureLog->write('Kafka email events: librdkafka error {error}: {reason}', ['error' => $error, 'reason' => $reason]);
        });

        return $conf;
    }
}
