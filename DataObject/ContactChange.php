<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\DataObject;

use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;

final class ContactChange
{
    /**
     * The event a Do Not Contact entry stands for, with the properties only that event has.
     *
     * @param EventName                  $eventName  Event name
     * @param array<string, string|null> $properties Properties by key
     */
    public function __construct(
        public readonly EventName $eventName,
        public readonly array $properties,
    ) {
    }
}
