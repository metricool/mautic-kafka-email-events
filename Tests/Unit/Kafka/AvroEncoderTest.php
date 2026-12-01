<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Kafka;

use MauticPlugin\KafkaEmailEventsBundle\Event\EmailEvent;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\AvroEncoder;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\EncodingFailedException;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Events;
use PHPUnit\Framework\TestCase;

final class AvroEncoderTest extends TestCase
{
    /**
     * A record starts with the magic byte and the 4-byte schema id, then the Avro body decodes back to the event.
     *
     * @return void
     */
    public function testRecordIsInTheConfluentWireFormat(): void
    {
        $event  = Events::opened(1, ['source' => 'mautic', 'emailId' => 4321, 'score' => 1.0]);
        $record = (new AvroEncoder())->record($event, 7);

        self::assertSame("\x00\x00\x00\x00\x07", substr($record->value, 0, 5));
        self::assertSame('user-1', $record->key);
        self::assertSame([
            'eventId'    => $event->eventId,
            'eventName'  => 'email_opened',
            'eventTime'  => $event->eventTime,
            'userId'     => 'user-1',
            'properties' => '{"source":"mautic","emailId":4321,"score":1.0}',
        ], $this->body($record->value));
    }

    /**
     * An event with no user and no properties carries null and an empty JSON object.
     *
     * @return void
     */
    public function testMissingUserAndPropertiesAreNullAndAnEmptyObject(): void
    {
        $event  = new EmailEvent('00000000-0000-5000-8000-000000000009', 'email_sent', 5, null, 42, []);
        $record = (new AvroEncoder())->record($event, 70000);

        self::assertSame("\x00\x00\x01\x11\x70", substr($record->value, 0, 5));
        self::assertSame('contact:42', $record->key);
        self::assertNull($this->body($record->value)['userId']);
        self::assertSame('{}', $this->body($record->value)['properties']);
    }

    /**
     * Properties that cannot be written as JSON fail the encoding instead of travelling broken.
     *
     * @return void
     */
    public function testPropertiesThatAreNotJsonFailTheEncoding(): void
    {
        $this->expectException(EncodingFailedException::class);

        (new AvroEncoder())->record(Events::opened(1, ['score' => NAN]), 7);
    }

    /**
     * Return the Avro body of a record, decoded with the plugin's schema.
     *
     * @param string $value Record value in the Confluent wire format
     *
     * @return array<string, mixed> Decoded body
     */
    private function body(string $value): array
    {
        $schema  = \AvroSchema::parse((string) file_get_contents(AvroEncoder::SCHEMA_FILE));
        $reader  = new \AvroIODatumReader($schema, $schema);
        $decoded = $reader->read(new \AvroIOBinaryDecoder(new \AvroStringIO(substr($value, 5))));
        self::assertIsArray($decoded);

        return $decoded;
    }
}
