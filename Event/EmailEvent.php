<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Event;

final class EmailEvent
{
    /**
     * One email event as it travels to Kafka.
     *
     * @param string               $eventId    Stable UUID version 5 of the event's name
     * @param string               $eventName  Event name, such as email_opened
     * @param int                  $eventTime  When it happened, epoch milliseconds in UTC
     * @param string|null          $userId     Application user id of the contact, null when unknown
     * @param int                  $contactId  Mautic contact id
     * @param array<string, mixed> $properties Event properties, sent as one JSON object
     */
    public function __construct(
        public readonly string $eventId,
        public readonly string $eventName,
        public readonly int $eventTime,
        public readonly ?string $userId,
        public readonly int $contactId,
        public readonly array $properties,
    ) {
    }

    /**
     * Return the Kafka message key: the user id, or the contact id when the contact has no user.
     *
     * @return string Message key
     */
    public function messageKey(): string
    {
        return $this->userId ?? 'contact:'.$this->contactId;
    }

    /**
     * Return the event as a plain array, the form it takes inside a queue message.
     *
     * @return array{eventId: string, eventName: string, eventTime: int, userId: string|null, contactId: int, properties: array<string, mixed>}
     */
    public function toArray(): array
    {
        return [
            'eventId'    => $this->eventId,
            'eventName'  => $this->eventName,
            'eventTime'  => $this->eventTime,
            'userId'     => $this->userId,
            'contactId'  => $this->contactId,
            'properties' => $this->properties,
        ];
    }

    /**
     * Build an event from the plain array a queue message holds.
     *
     * @param mixed $data Decoded event
     *
     * @return self The event
     *
     * @throws InvalidEventException When a field is missing or has the wrong type
     */
    public static function fromArray(mixed $data): self
    {
        if (!is_array($data)) {
            throw new InvalidEventException('An event must be an object.');
        }

        $userId = $data['userId'] ?? null;
        if (null !== $userId && !is_string($userId)) {
            throw new InvalidEventException('An event\'s userId must be a string or null.');
        }

        return new self(
            self::stringField($data, 'eventId'),
            self::stringField($data, 'eventName'),
            self::intField($data, 'eventTime'),
            $userId,
            self::intField($data, 'contactId'),
            self::propertiesField($data),
        );
    }

    /**
     * Return a required string field of a decoded event.
     *
     * @param array<mixed> $data Decoded event
     * @param string       $name Field name
     *
     * @return string The field
     *
     * @throws InvalidEventException When the field is missing or not a string
     */
    private static function stringField(array $data, string $name): string
    {
        $value = $data[$name] ?? null;
        if (!is_string($value)) {
            throw new InvalidEventException(sprintf('An event\'s %s must be a string.', $name));
        }

        return $value;
    }

    /**
     * Return a required integer field of a decoded event.
     *
     * @param array<mixed> $data Decoded event
     * @param string       $name Field name
     *
     * @return int The field
     *
     * @throws InvalidEventException When the field is missing or not an integer
     */
    private static function intField(array $data, string $name): int
    {
        $value = $data[$name] ?? null;
        if (!is_int($value)) {
            throw new InvalidEventException(sprintf('An event\'s %s must be an integer.', $name));
        }

        return $value;
    }

    /**
     * Return the properties of a decoded event, an object keyed by name.
     *
     * @param array<mixed> $data Decoded event
     *
     * @return array<string, mixed> The properties
     *
     * @throws InvalidEventException When properties are missing or not an object
     */
    private static function propertiesField(array $data): array
    {
        $properties = $data['properties'] ?? null;
        if (!is_array($properties) || ([] !== $properties && array_is_list($properties))) {
            throw new InvalidEventException('An event\'s properties must be an object.');
        }

        $named = [];
        foreach ($properties as $name => $value) {
            $named[(string) $name] = $value;
        }

        return $named;
    }
}
