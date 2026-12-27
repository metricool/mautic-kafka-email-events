<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Buffer;

use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;

final class SendContacts
{
    public const MAX_CONTACTS = 5000;

    /**
     * Contacts of the sends whose record is not saved yet, by tracking hash.
     *
     * @var array<string, SendContact>
     */
    private array $contacts = [];

    /**
     * Keep the contact of a send until its record is saved. The oldest one is dropped when too many wait, since a send can end without a record.
     *
     * @param string      $trackingHash Tracking hash of the send
     * @param SendContact $contact      Contact of the send
     *
     * @return void
     */
    public function keep(string $trackingHash, SendContact $contact): void
    {
        $this->contacts[$trackingHash] = $contact;
        if (count($this->contacts) > self::MAX_CONTACTS) {
            unset($this->contacts[array_key_first($this->contacts)]);
        }
    }

    /**
     * Return the contact of a send and forget it.
     *
     * @param string $trackingHash Tracking hash of the send
     *
     * @return SendContact|null The contact, null when the send was not seen
     */
    public function take(string $trackingHash): ?SendContact
    {
        $contact = $this->contacts[$trackingHash] ?? null;
        unset($this->contacts[$trackingHash]);

        return $contact;
    }
}
