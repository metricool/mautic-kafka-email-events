<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Kafka;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;

final class AvroEncoder
{
    public const SCHEMA_FILE = __DIR__.'/../Config/email-event.avsc';

    private const MAGIC_BYTE = "\x00";

    private ?\AvroSchema $schema = null;

    /**
     * Return an event as a Kafka record in the Confluent wire format: the magic byte, the 4-byte schema id, then the Avro body.
     *
     * @param EmailEvent $event    Event to encode
     * @param int        $schemaId Schema registry id of the event schema
     *
     * @return KafkaRecord Record keyed by the event's message key
     *
     * @throws EncodingFailedException When the event does not fit the schema or its properties are not JSON
     */
    public function record(EmailEvent $event, int $schemaId): KafkaRecord
    {
        try {
            $datum = [
                'eventId'    => $event->eventId,
                'eventName'  => $event->eventName,
                'eventTime'  => $event->eventTime,
                'userId'     => $event->userId,
                'properties' => $this->propertiesJson($event->properties),
            ];

            $body   = new \AvroStringIO();
            $writer = new \AvroIODatumWriter($this->schema());
            $writer->write($datum, new \AvroIOBinaryEncoder($body));
        } catch (\AvroException|\JsonException $exception) {
            throw new EncodingFailedException(sprintf('Event %s does not fit the schema: %s', $event->eventId, $exception->getMessage()), 0, $exception);
        }

        return new KafkaRecord($event->messageKey(), self::MAGIC_BYTE.pack('N', $schemaId).$body->string());
    }

    /**
     * Return the properties as one JSON object, an empty object when there are none.
     *
     * @param array<string, mixed> $properties Event properties
     *
     * @return string JSON object
     *
     * @throws \JsonException When a value cannot be written as JSON
     */
    private function propertiesJson(array $properties): string
    {
        if ([] === $properties) {
            return '{}';
        }

        return json_encode($properties, JSON_THROW_ON_ERROR | JSON_PRESERVE_ZERO_FRACTION | JSON_UNESCAPED_SLASHES | JSON_UNESCAPED_UNICODE);
    }

    /**
     * Return the event schema, parsed once from the plugin's schema file.
     *
     * @return \AvroSchema Parsed schema
     *
     * @throws \AvroSchemaParseException When the schema file is not a valid schema
     */
    private function schema(): \AvroSchema
    {
        return $this->schema ??= \AvroSchema::parse((string) file_get_contents(self::SCHEMA_FILE));
    }
}
