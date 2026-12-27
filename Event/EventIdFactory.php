<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Event;

use Ramsey\Uuid\Uuid;

final class EventIdFactory
{
    public const NAMESPACE = '274dc466-6f31-49ba-8bfb-c14aec4e1af7';

    /**
     * Return the id of a send: one per email stat.
     *
     * @param string $environment Environment name
     * @param int    $statId      Email stat id
     *
     * @return string UUID version 5
     */
    public function emailSent(string $environment, int $statId): string
    {
        return $this->idOf($environment, EventName::EmailSent, $statId);
    }

    /**
     * Return the id of an open: one per stat and open time.
     *
     * @param string $environment Environment name
     * @param int    $statId      Email stat id
     * @param int    $openTime    Open time, epoch milliseconds
     *
     * @return string UUID version 5
     */
    public function emailOpened(string $environment, int $statId, int $openTime): string
    {
        return $this->idOf($environment, EventName::EmailOpened, $statId, $openTime);
    }

    /**
     * Return the id of a click: one per page hit.
     *
     * @param string $environment Environment name
     * @param int    $hitId       Page hit id
     *
     * @return string UUID version 5
     */
    public function emailLinkClicked(string $environment, int $hitId): string
    {
        return $this->idOf($environment, EventName::EmailLinkClicked, $hitId);
    }

    /**
     * Return the id of a bounce, complaint or unsubscribe, built from the contact, the email and the time the change was added, since Mautic rewrites some of those rows in place.
     *
     * @param string    $environment Environment name
     * @param EventName $eventName   Event name
     * @param int       $contactId   Contact id
     * @param int|null  $emailId     Email id, null when the change came from no email
     * @param int       $addedTime   Time the change was added, epoch milliseconds
     *
     * @return string UUID version 5
     */
    public function contactChange(string $environment, EventName $eventName, int $contactId, ?int $emailId, int $addedTime): string
    {
        return $this->idOf($environment, $eventName, $contactId, $emailId ?? 0, $addedTime);
    }

    /**
     * Return the UUID version 5 of an event's environment, name and source numbers, in the plugin's namespace.
     *
     * @param string    $environment      Environment name
     * @param EventName $eventName        Event name
     * @param int       ...$sourceNumbers Ids and times that name the fact in Mautic
     *
     * @return string UUID version 5
     */
    private function idOf(string $environment, EventName $eventName, int ...$sourceNumbers): string
    {
        return Uuid::uuid5(self::NAMESPACE, implode(':', [$environment, $eventName->value, ...$sourceNumbers]))->toString();
    }
}
