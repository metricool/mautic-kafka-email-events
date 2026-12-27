<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use Mautic\LeadBundle\Entity\Lead;
use MauticPlugin\KafkaEmailEventsBundle\Database\MauticRecords;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\SendContact;
use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;

final class ContactReader
{
    public const NO_PLAN = 'none';

    /**
     * Read the user id and the plan of a contact, and nothing else about it.
     *
     * @param EventSettings   $eventSettings   Names the user id field
     * @param MappingSettings $mappingSettings Names the plan fields
     * @param MauticRecords   $records         Mautic's records, for a contact whose fields are not in memory
     */
    public function __construct(
        private readonly EventSettings $eventSettings,
        private readonly MappingSettings $mappingSettings,
        private readonly MauticRecords $records,
    ) {
    }

    /**
     * Return the contact of a send as the send holds it, without a query.
     *
     * @param array<mixed>|Lead|null $contact Contact of the send
     *
     * @return SendContact The user id and the plan
     */
    public function sendContact(array|Lead|null $contact): SendContact
    {
        $fields = $contact instanceof Lead ? $contact->getProfileFields() : $contact;
        if (!is_array($fields)) {
            return new SendContact();
        }

        return new SendContact(self::userId($fields[$this->eventSettings->userIdField()] ?? null), $this->plan($fields));
    }

    /**
     * Return the user id of a contact, from memory when its fields are there.
     *
     * @param Lead $contact Contact
     *
     * @return string|null User id, null when the contact has none or no field is set
     */
    public function userIdOf(Lead $contact): ?string
    {
        $fieldAlias = $this->eventSettings->userIdField();
        if ('' === $fieldAlias) {
            return null;
        }

        return self::userId($contact->hasFields() ? $contact->getFieldValue($fieldAlias) : $this->records->contactFieldValue($contact->getId(), $fieldAlias));
    }

    /**
     * Return the plan of a contact: the first plan whose field says yes.
     *
     * @param array<mixed> $fields Field values by alias
     *
     * @return string|null Plan, "none" when no field says yes, null when the plans are not set or a field is missing
     */
    private function plan(array $fields): ?string
    {
        $planFields = $this->mappingSettings->planFields();
        foreach ($planFields as $plan => $fieldAlias) {
            if (!array_key_exists($fieldAlias, $fields)) {
                return null;
            }

            if (filter_var($fields[$fieldAlias], FILTER_VALIDATE_BOOL)) {
                return (string) $plan;
            }
        }

        return [] === $planFields ? null : self::NO_PLAN;
    }

    /**
     * Return a field value as a user id. An empty value and 0 mean the contact has no user.
     *
     * @param mixed $value Field value
     *
     * @return string|null User id
     */
    private static function userId(mixed $value): ?string
    {
        $userId = match (true) {
            is_float($value)  => sprintf('%.0F', $value),
            is_scalar($value) => trim((string) $value),
            default           => '',
        };

        return in_array($userId, ['', '0'], true) ? null : $userId;
    }
}
