<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Message;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;

final class EmailEventBatch
{
    /**
     * One queue message holding up to a batch of events.
     *
     * @param list<EmailEvent> $events Events in the order they happened
     */
    public function __construct(public readonly array $events)
    {
    }
}
