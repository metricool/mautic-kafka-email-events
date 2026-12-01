<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Settings;

use MauticPlugin\KafkaEmailEventsBundle\Settings\EventSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Parameters;
use PHPUnit\Framework\TestCase;

final class EventSettingsTest extends TestCase
{
    use Parameters;

    /**
     * The plugin is off by default.
     *
     * @return void
     */
    public function testOffByDefault(): void
    {
        $settings = new EventSettings($this->parameters([]));

        self::assertFalse($settings->isEnabled());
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
        self::assertTrue((new EventSettings($this->parameters([EventSettings::ENABLED => true, EventSettings::ENVIRONMENT => ' lab '])))->isEnabled());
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
}
