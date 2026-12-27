<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\DataObject;

final class SendContact
{
    /**
     * What the contact of a send looked like when the email was sent.
     *
     * @param string|null $userId         Application user id, null when the contact has none
     * @param string|null $plan           Plan of the contact, null when it is not known
     * @param bool        $isInternalSend Whether the email went to a colleague and not to the contact
     */
    public function __construct(
        public readonly ?string $userId = null,
        public readonly ?string $plan = null,
        public readonly bool $isInternalSend = false,
    ) {
    }
}
