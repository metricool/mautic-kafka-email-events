<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Kafka;

interface EventProducer
{
    /**
     * Write records to Kafka and return only once Kafka has acknowledged every one of them.
     *
     * @param list<KafkaRecord> $records Records to write, in order
     *
     * @return void
     *
     * @throws DeliveryFailedException When any record was not acknowledged in time
     */
    public function deliver(array $records): void;
}
