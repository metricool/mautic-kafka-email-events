<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Kafka;

final class KafkaRecord
{
    /**
     * One Kafka record ready to write.
     *
     * @param string $key   Message key
     * @param string $value Confluent wire format bytes: magic byte, schema id, Avro body
     */
    public function __construct(
        public readonly string $key,
        public readonly string $value,
    ) {
    }
}
