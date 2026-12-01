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
     * Slashes and characters beyond ASCII in the properties travel as they are, not as JSON escapes.
     *
     * @return void
     */
    public function testPropertiesKeepSlashesAndUnicodeUnescaped(): void
    {
        $event  = Events::opened(1, ['url' => 'https://example.com/a/b', 'subject' => 'Olé ✓']);
        $record = (new AvroEncoder())->record($event, 7);

        self::assertSame('{"url":"https://example.com/a/b","subject":"Olé ✓"}', $this->body($record->value)['properties']);
    }

    /**
     * Properties that cannot be written as JSON fail the encoding instead of travelling broken, with the JSON error as the cause.
     *
     * @return void
     */
    public function testPropertiesThatAreNotJsonFailTheEncoding(): void
    {
        $failure = $this->encodingFailure(new AvroEncoder(), Events::opened(1, ['score' => NAN]));

        self::assertSame('Event 00000000-0000-5000-8000-000000000001 does not fit the schema: Inf and NaN cannot be JSON encoded', $failure->getMessage());
        self::assertSame(0, $failure->getCode());
        self::assertInstanceOf(\JsonException::class, $failure->getPrevious());
    }

    /**
     * An event that does not fit the schema the encoder holds fails the encoding, with the Avro error as the cause.
     *
     * @return void
     */
    public function testEventThatDoesNotFitTheSchemaFailsTheEncoding(): void
    {
        $encoder = new AvroEncoder();
        $this->schemaProperty()->setValue($encoder, \AvroSchema::parse('{"type": "record", "name": "Event", "fields": [{"name": "eventTime", "type": "int"}]}'));

        $failure = $this->encodingFailure($encoder, Events::opened());
        $cause   = $failure->getPrevious();

        self::assertInstanceOf(\AvroIOTypeException::class, $cause);
        self::assertSame('Event 00000000-0000-5000-8000-000000000001 does not fit the schema: '.$cause->getMessage(), $failure->getMessage());
        self::assertSame(0, $failure->getCode());
    }

    /**
     * The encoder parses the schema file once and reuses that schema for every later record.
     *
     * @return void
     */
    public function testSchemaIsParsedOnceForAllRecords(): void
    {
        $encoder = new AvroEncoder();
        $encoder->record(Events::opened(1), 7);
        $schema = $this->schemaProperty()->getValue($encoder);
        $encoder->record(Events::opened(2), 7);

        self::assertInstanceOf(\AvroSchema::class, $schema);
        self::assertSame($schema, $this->schemaProperty()->getValue($encoder));
    }

    /**
     * Return the failure an encoder raises for an event, failing the test when the event encodes.
     *
     * @param AvroEncoder $encoder Encoder under test
     * @param EmailEvent  $event   Event that must not encode
     *
     * @return EncodingFailedException The failure
     */
    private function encodingFailure(AvroEncoder $encoder, EmailEvent $event): EncodingFailedException
    {
        try {
            $encoder->record($event, 7);
        } catch (EncodingFailedException $failure) {
            return $failure;
        }

        self::fail('The event was encoded.');
    }

    /**
     * Return the private property that holds the encoder's parsed schema.
     *
     * @return \ReflectionProperty The schema property
     */
    private function schemaProperty(): \ReflectionProperty
    {
        return new \ReflectionProperty(AvroEncoder::class, 'schema');
    }

    /**
     * Return the Avro body of a record, decoded with the plugin's schema.
     *
     * @param string $value Record value in the Confluent wire format
     *
     * @return array<mixed> Decoded body
     */
    private function body(string $value): array
    {
        $schema  = \AvroSchema::parse((string) file_get_contents(AvroEncoder::SCHEMA_FILE));
        $decoded = (new \AvroIODatumReader())->read_data($schema, $schema, new \AvroIOBinaryDecoder(new \AvroStringIO(substr($value, 5))));
        self::assertIsArray($decoded);

        return $decoded;
    }
}
