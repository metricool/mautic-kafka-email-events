<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Kafka;

use MauticPlugin\KafkaEmailEventsBundle\Kafka\DeliveryFailedException;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\KafkaRecord;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\RdKafkaEventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Parameters;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\TestCase;

final class RdKafkaEventProducerTest extends TestCase
{
    use Parameters;

    /**
     * Nothing to write needs no Kafka and no extension.
     *
     * @return void
     */
    public function testNoRecordsNeedNoKafka(): void
    {
        $producer = new RdKafkaEventProducer(new KafkaSettings($this->parameters([])), new SpyLogger());

        $producer->deliver([]);

        $this->addToAssertionCount(1);
    }

    /**
     * Without the rdkafka extension a delivery fails, so the batch stays in the queue.
     *
     * @return void
     */
    public function testMissingExtensionFailsTheDelivery(): void
    {
        if (extension_loaded('rdkafka')) {
            self::markTestSkipped('The rdkafka extension is loaded.');
        }

        $producer = new RdKafkaEventProducer(new KafkaSettings($this->parameters([])), new SpyLogger());

        $this->expectException(DeliveryFailedException::class);
        $this->expectExceptionMessage('rdkafka');

        $producer->deliver([new KafkaRecord('user-1', "\x00\x00\x00\x00\x07")]);
    }
}
