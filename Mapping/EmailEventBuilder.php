<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use MauticPlugin\KafkaEmailEventsBundle\DataObject\EventSubject;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;
use MauticPlugin\KafkaEmailEventsBundle\Event\PropertyKey;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;

final class EmailEventBuilder
{
    public const SOURCE = 'mautic';

    public const CONTRACT_VERSION = 1;

    /**
     * Build events with the properties every event has.
     *
     * @param EventSettings $settings Names the environment
     */
    public function __construct(private readonly EventSettings $settings)
    {
    }

    /**
     * Return a time as whole seconds in epoch milliseconds. The database keeps whole seconds, so an event read again from it gets the same time and the same id.
     *
     * @param \DateTimeInterface $moment Time in any time zone
     *
     * @return int Epoch milliseconds
     */
    public static function epochMilliseconds(\DateTimeInterface $moment): int
    {
        return $moment->getTimestamp() * 1000;
    }

    /**
     * Return an event. Every property is always there, null when it is not known.
     *
     * @param EventName                  $eventName     Event name
     * @param string                     $eventId       Event id
     * @param int                        $eventTime     When it happened, epoch milliseconds
     * @param EventSubject               $subject       Contact, email and send of the event
     * @param array<string, string|null> $ownProperties Properties only this event has, by key
     *
     * @return EmailEvent The event
     */
    public function build(EventName $eventName, string $eventId, int $eventTime, EventSubject $subject, array $ownProperties): EmailEvent
    {
        return new EmailEvent($eventId, $eventName->value, $eventTime, $subject->userId, $subject->contactId, [
            PropertyKey::Source->value          => self::SOURCE,
            PropertyKey::Environment->value     => $this->settings->environment(),
            PropertyKey::ContractVersion->value => self::CONTRACT_VERSION,
            PropertyKey::ContactId->value       => $subject->contactId,
            PropertyKey::EmailId->value         => $subject->emailId,
            PropertyKey::EmailName->value       => $subject->email?->getName(),
            PropertyKey::EmailLanguage->value   => $subject->email?->getLanguage(),
            PropertyKey::EmailCategory->value   => $subject->email?->getCategory()?->getAlias(),
            PropertyKey::SendType->value        => $subject->send->type?->value,
            PropertyKey::SegmentId->value       => $subject->send->segmentId,
            PropertyKey::CampaignId->value      => $subject->send->campaignId,
            PropertyKey::CampaignEventId->value => $subject->send->campaignEventId,
            PropertyKey::SendRecordId->value    => $subject->send->recordId,
        ] + $ownProperties);
    }
}
