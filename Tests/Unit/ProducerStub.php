<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use MauticPlugin\KafkaEmailEventsBundle\Kafka\DeliveryFailedException;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\EventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\KafkaRecord;

final class ProducerStub implements EventProducer
{
    /**
     * Records Kafka acknowledged.
     *
     * @var list<KafkaRecord>
     */
    public array $delivered = [];

    /**
     * A Kafka stand-in that acknowledges records, or fails every delivery when told to.
     *
     * @param bool          $isFailing   Whether every delivery fails
     * @param \Closure|null $onDelivery  Called after each delivery, for example to move a clock
     * @param string|null   $tooLargeKey Key of the records left out as too large
     */
    public function __construct(
        private readonly bool $isFailing = false,
        private readonly ?\Closure $onDelivery = null,
        private readonly ?string $tooLargeKey = null,
    ) {
    }

    /**
     * Keep the records as delivered, or fail.
     *
     * @param list<KafkaRecord> $records Records to write
     *
     * @return int Number of records kept
     *
     * @throws DeliveryFailedException When the stub is set to fail
     */
    public function deliver(array $records): int
    {
        if ($this->isFailing) {
            throw new DeliveryFailedException('Kafka is down.');
        }

        $acknowledged = array_filter($records, fn (KafkaRecord $record): bool => $record->key !== $this->tooLargeKey);
        array_push($this->delivered, ...$acknowledged);
        if (null !== $this->onDelivery) {
            ($this->onDelivery)();
        }

        return count($acknowledged);
    }
}
