<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Kafka;

use MauticPlugin\KafkaEmailEventsBundle\Kafka\DeliveryFailedException;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\KafkaRecord;
use MauticPlugin\KafkaEmailEventsBundle\Kafka\RdKafkaEventProducer;
use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Settings\KafkaSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\Group;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;

final class RdKafkaEventProducerTest extends AbstractParametersTestCase
{
    private const ADDRESS_WITHOUT_KAFKA = '127.0.0.1:1';

    /**
     * Nothing to write needs no Kafka and no extension.
     *
     * @return void
     */
    public function testNoRecordsNeedNoKafka(): void
    {
        self::assertSame(0, $this->producer(new SpyLogger(), [])->deliver([]));
    }

    /**
     * Without the rdkafka extension a delivery fails, so the batch stays in the queue.
     *
     * @return void
     */
    public function testMissingExtensionFailsTheDelivery(): void
    {
        if (extension_loaded('rdkafka')) {
            self::markTestSkipped('The rdkafka extension is loaded.');
        }

        $this->expectException(DeliveryFailedException::class);
        $this->expectExceptionMessage('rdkafka');

        $this->producer(new SpyLogger(), [])->deliver([new KafkaRecord('user-1', 'value')]);
    }

    /**
     * A setting librdkafka does not accept fails the delivery with its name, so the batch stays in the queue.
     *
     * @param array<string, mixed> $settings    Settings with one wrong value
     * @param string               $settingName Name librdkafka gives the wrong setting
     *
     * @return void
     */
    #[DataProvider('wrongSettings')]
    #[Group('librdkafka')]
    #[RequiresPhpExtension('rdkafka')]
    public function testWrongSettingFailsTheDelivery(array $settings, string $settingName): void
    {
        $producer = $this->producer(new SpyLogger(), $settings);

        $this->expectException(DeliveryFailedException::class);
        $this->expectExceptionMessage($settingName);

        $producer->deliver([new KafkaRecord('user-1', 'value')]);
    }

    /**
     * Return settings librdkafka does not accept with the name it gives each one.
     *
     * @return iterable<string, array{array<string, mixed>, string}> Settings and librdkafka's name by case
     */
    public static function wrongSettings(): iterable
    {
        yield 'misspelled protocol' => [[KafkaSettings::SECURITY_PROTOCOL => 'plaintxt'], 'security.protocol'];
        yield 'missing CA file' => [[KafkaSettings::SECURITY_PROTOCOL => 'ssl', KafkaSettings::CA_FILE => '/not/there/ca.crt'], 'ssl.ca.location'];
        yield 'sign-in without a user' => [[KafkaSettings::SECURITY_PROTOCOL => 'sasl_plaintext', KafkaSettings::SASL_MECHANISM => 'SCRAM-SHA-512'], 'sasl.username'];
    }

    /**
     * A Kafka that does not answer fails the delivery with librdkafka's reason.
     *
     * @return void
     */
    #[Group('librdkafka')]
    #[RequiresPhpExtension('rdkafka')]
    public function testKafkaThatDoesNotAnswerFailsTheDelivery(): void
    {
        $producer = $this->producer(new SpyLogger(), [KafkaSettings::DELIVERY_TIMEOUT_MS => 1000]);

        $this->expectException(DeliveryFailedException::class);
        $this->expectExceptionMessageMatches('/^Kafka did not acknowledge every one of 2 records: Local: .*[Tt]imed out\.$/');

        $producer->deliver([new KafkaRecord('user-1', 'value'), new KafkaRecord('user-2', 'value')]);
    }

    /**
     * A record larger than librdkafka ever sends is logged with its size and key, left out and not counted, so it cannot block the queue.
     *
     * @return void
     */
    #[Group('librdkafka')]
    #[RequiresPhpExtension('rdkafka')]
    public function testRecordTooLargeIsLoggedAndLeftOut(): void
    {
        $logger = new SpyLogger();

        self::assertSame(0, $this->producer($logger, [])->deliver([new KafkaRecord('user-1', str_repeat('x', 1000001))]));
        self::assertContains([
            'level'   => 'error',
            'message' => 'Kafka email events: a record of {size} bytes with key {key} is too large and was left out.',
            'context' => ['size' => 1000001, 'key' => 'user-1'],
        ], $logger->records);
    }

    /**
     * Return a producer for an address where no Kafka listens.
     *
     * @param SpyLogger            $logger   Logger
     * @param array<string, mixed> $settings Settings added to the address and the topic
     *
     * @return RdKafkaEventProducer The producer
     */
    private function producer(SpyLogger $logger, array $settings): RdKafkaEventProducer
    {
        return new RdKafkaEventProducer(
            new KafkaSettings($this->parameters($settings + [KafkaSettings::BROKERS => self::ADDRESS_WITHOUT_KAFKA, KafkaSettings::TOPIC => 'email-events'])),
            new FailureLog($logger),
        );
    }
}
