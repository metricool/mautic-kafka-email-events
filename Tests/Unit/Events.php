<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;

final class Events
{
    /**
     * Return a valid event with fake ids, numbered so tests can tell events apart.
     *
     * @param int                  $number     Number that goes into the ids
     * @param array<string, mixed> $properties Properties of the event
     *
     * @return EmailEvent The event
     */
    public static function opened(int $number = 1, array $properties = ['source' => 'mautic', 'emailId' => 4321]): EmailEvent
    {
        return new EmailEvent(
            sprintf('00000000-0000-5000-8000-%012d', $number),
            'email_opened',
            1796116500000 + $number,
            'user-'.$number,
            987654 + $number,
            $properties,
        );
    }
}
