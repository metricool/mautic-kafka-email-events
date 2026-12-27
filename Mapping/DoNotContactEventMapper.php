<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use Mautic\LeadBundle\Entity\DoNotContact;
use Mautic\LeadBundle\Entity\Lead;
use Mautic\LeadBundle\Event\ChannelSubscriptionChange;
use MauticPlugin\KafkaEmailEventsBundle\Database\MauticRecords;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\EventSubject;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendDetails;
use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventIdFactory;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use Psr\Clock\ClockInterface;

final class DoNotContactEventMapper
{
    public const CHANNEL = 'email';

    public const NEW_ENTRY_SECONDS = 60;

    /**
     * Turn a contact's new Do Not Contact entry into a bounce, a spam complaint or an unsubscribe.
     *
     * @param EventSettings             $settings       Names the environment
     * @param EventIdFactory            $eventIdFactory Makes the event ids
     * @param EmailEventBuilder         $eventBuilder   Builds the events
     * @param ContactReader             $contactReader  Reads the contact's user id
     * @param DoNotContactCommentReader $commentReader  Tells what a comment means
     * @param MauticRecords             $records        Mautic's records
     * @param ClockInterface            $clock          Clock for the age of an entry
     */
    public function __construct(
        private readonly EventSettings $settings,
        private readonly EventIdFactory $eventIdFactory,
        private readonly EmailEventBuilder $eventBuilder,
        private readonly ContactReader $contactReader,
        private readonly DoNotContactCommentReader $commentReader,
        private readonly MauticRecords $records,
        private readonly ClockInterface $clock,
    ) {
    }

    /**
     * Return the event of a change of a contact's email subscription.
     *
     * @param ChannelSubscriptionChange $change Change Mautic just saved
     *
     * @return EmailEvent|null The event, null when the change is no bounce, complaint or unsubscribe of an email
     */
    public function event(ChannelSubscriptionChange $change): ?EmailEvent
    {
        $contact       = $change->getLead();
        $entry         = self::CHANNEL === $change->getChannel() ? $this->newEntry($contact, $change->getNewStatus()) : null;
        $contactChange = null === $entry ? null : $this->commentReader->contactChange($entry->getReason(), (string) $entry->getComments());
        if (null === $entry || null === $contactChange) {
            return null;
        }

        $channelId = $entry->getChannelId();
        $emailId   = is_numeric($channelId) && (int) $channelId > 0 ? (int) $channelId : null;
        $addedTime = EmailEventBuilder::epochMilliseconds($entry->getDateAdded());

        return $this->eventBuilder->build(
            $contactChange->eventName,
            $this->eventIdFactory->contactChange($this->settings->environment(), $contactChange->eventName, $contact->getId(), $emailId, $addedTime),
            $addedTime,
            new EventSubject(
                $contact->getId(),
                $this->contactReader->userIdOf($contact),
                $emailId,
                null === $emailId ? null : $this->records->email($emailId),
                new SendDetails(),
            ),
            $contactChange->properties,
        );
    }

    /**
     * Return the newest email entry with a reason, if it was added just now. A contact merge copies entries with their old date, and those were already sent for the other contact.
     *
     * @param Lead $contact Contact
     * @param int  $reason  Reason the change names
     *
     * @return DoNotContact|null The entry, null when there is none or it is a copy
     */
    private function newEntry(Lead $contact, int $reason): ?DoNotContact
    {
        $newestEntry = null;
        foreach ($contact->getDoNotContact() as $entry) {
            if (self::CHANNEL !== $entry->getChannel() || $reason !== $entry->getReason()) {
                continue;
            }

            if (null === $newestEntry || $entry->getDateAdded() > $newestEntry->getDateAdded()) {
                $newestEntry = $entry;
            }
        }

        $oldestNewTime = $this->clock->now()->getTimestamp() - self::NEW_ENTRY_SECONDS;

        return null !== $newestEntry && $newestEntry->getDateAdded()->getTimestamp() >= $oldestNewTime ? $newestEntry : null;
    }
}
