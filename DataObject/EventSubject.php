<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\DataObject;

use Mautic\EmailBundle\Entity\Email;

final class EventSubject
{
    /**
     * The contact, the email and the send an event is about.
     *
     * @param int         $contactId Contact id
     * @param string|null $userId    Application user id of the contact, null when it has none
     * @param int|null    $emailId   Email id, null when the event belongs to no email
     * @param Email|null  $email     The email, null when the event belongs to none or the email was deleted
     * @param SendDetails $send      The send
     */
    public function __construct(
        public readonly int $contactId,
        public readonly ?string $userId,
        public readonly ?int $emailId,
        public readonly ?Email $email,
        public readonly SendDetails $send,
    ) {
    }
}
