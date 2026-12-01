<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Settings;

use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class EventSettingsTest extends AbstractParametersTestCase
{
    /**
     * The plugin is off by default.
     *
     * @return void
     */
    public function testOffByDefault(): void
    {
        $settings = new EventSettings($this->parameters([]));

        self::assertFalse($settings->isEnabled());
        self::assertSame('', $settings->environment());
        self::assertSame(500, $settings->batchSize());
        self::assertSame(10, $settings->batchMaxAgeSeconds());
        self::assertSame('', $settings->userIdField());
    }

    /**
     * Events are collected only when the switch is on and an environment is named.
     *
     * @return void
     */
    public function testOnNeedsTheSwitchAndAnEnvironment(): void
    {
        self::assertFalse((new EventSettings($this->parameters([EventSettings::ENABLED => true])))->isEnabled());
        self::assertFalse((new EventSettings($this->parameters([EventSettings::ENABLED => true, EventSettings::ENVIRONMENT => '  '])))->isEnabled());
        self::assertFalse((new EventSettings($this->parameters([EventSettings::ENABLED => false, EventSettings::ENVIRONMENT => 'lab'])))->isEnabled());
        self::assertFalse((new EventSettings($this->parameters([EventSettings::ENVIRONMENT => 'lab'])))->isEnabled());
        self::assertTrue((new EventSettings($this->parameters([EventSettings::ENABLED => true, EventSettings::ENVIRONMENT => ' lab '])))->isEnabled());
        self::assertTrue((new EventSettings($this->parameters([EventSettings::ENABLED => 1, EventSettings::ENVIRONMENT => 'lab'])))->isEnabled());
    }

    /**
     * Values are trimmed, numbers kept at least 1, and unreadable values fall back to the defaults.
     *
     * @return void
     */
    public function testValuesAreCleaned(): void
    {
        $settings = new EventSettings($this->parameters([
            EventSettings::ENVIRONMENT           => ' production ',
            EventSettings::BATCH_SIZE            => 0,
            EventSettings::BATCH_MAX_AGE_SECONDS => 'soon',
            EventSettings::USER_ID_FIELD         => ' userid ',
        ]));

        self::assertSame('production', $settings->environment());
        self::assertSame(1, $settings->batchSize());
        self::assertSame(10, $settings->batchMaxAgeSeconds());
        self::assertSame('userid', $settings->userIdField());
        self::assertSame('', (new EventSettings($this->parameters([EventSettings::ENVIRONMENT => ['lab']])))->environment());
    }

    /**
     * Number and boolean values of the text settings come back as their text.
     *
     * @return void
     */
    public function testScalarTextValuesAreReadAsText(): void
    {
        $settings = new EventSettings($this->parameters([
            EventSettings::ENVIRONMENT   => 2026,
            EventSettings::USER_ID_FIELD => true,
        ]));

        self::assertSame('2026', $settings->environment());
        self::assertSame('1', $settings->userIdField());
    }

    /**
     * The batch size and the batch age keep numeric values of at least 1 and fall back to their defaults otherwise.
     *
     * @param mixed $configuredValue Value set for both settings
     * @param int   $expectedSize    Batch size expected
     * @param int   $expectedSeconds Batch age in seconds expected
     *
     * @return void
     */
    #[DataProvider('batchNumbers')]
    public function testBatchNumbersAreAtLeastOne(mixed $configuredValue, int $expectedSize, int $expectedSeconds): void
    {
        $settings = new EventSettings($this->parameters([
            EventSettings::BATCH_SIZE            => $configuredValue,
            EventSettings::BATCH_MAX_AGE_SECONDS => $configuredValue,
        ]));

        self::assertSame($expectedSize, $settings->batchSize());
        self::assertSame($expectedSeconds, $settings->batchMaxAgeSeconds());
    }

    /**
     * Return configured batch values with the batch size and batch age each one gives.
     *
     * @return iterable<string, array{mixed, int, int}> Configured value, batch size and batch age by case
     */
    public static function batchNumbers(): iterable
    {
        yield 'negative' => [-5, 1, 1];
        yield 'zero' => [0, 1, 1];
        yield 'one' => [1, 1, 1];
        yield 'two' => [2, 2, 2];
        yield 'numeric text' => ['250', 250, 250];
        yield 'decimal text' => ['2.9', 2, 2];
        yield 'not numeric' => ['soon', 500, 10];
        yield 'empty' => [null, 500, 10];
    }
}
