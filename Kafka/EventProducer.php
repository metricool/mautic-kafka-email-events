<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Kafka;

interface EventProducer
{
    /**
     * Write records to Kafka and return only once Kafka has acknowledged every one of them. A record too large to ever be written is logged and left out.
     *
     * @param list<KafkaRecord> $records Records to write, in order
     *
     * @return int Number of records Kafka acknowledged
     *
     * @throws DeliveryFailedException When any other record was not acknowledged in time
     */
    public function deliver(array $records): int;
}
