<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Settings;

use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\AbstractParametersTestCase;
use PHPUnit\Framework\Attributes\DataProvider;

final class MappingSettingsTest extends AbstractParametersTestCase
{
    /**
     * Without settings there are no plans and only Mautic's own unsubscribes.
     *
     * @return void
     */
    public function testEmptyByDefault(): void
    {
        $settings = new MappingSettings($this->parameters([]));

        self::assertSame([], $settings->planFields());
        self::assertSame([], $settings->unsubscribeSources());
        self::assertSame([], $settings->unsubscribeReasons());
    }

    /**
     * Each setting is read from its own parameter, in the order written.
     *
     * @return void
     */
    public function testReadsEachSetting(): void
    {
        $settings = new MappingSettings($this->parameters([
            MappingSettings::PLAN_FIELDS         => ['paid' => 'has_paid', 'free' => 'is_free'],
            MappingSettings::UNSUBSCRIBE_SOURCES => ['page:saved' => 'preference_center'],
            MappingSettings::UNSUBSCRIBE_REASONS => ['Too many emails' => 'too_many_emails'],
        ]));

        self::assertSame(['paid' => 'has_paid', 'free' => 'is_free'], $settings->planFields());
        self::assertSame(['page:saved' => 'preference_center'], $settings->unsubscribeSources());
        self::assertSame(['Too many emails' => 'too_many_emails'], $settings->unsubscribeReasons());
    }

    /**
     * Entries that are no text are left out, and a value that is no list counts as empty.
     *
     * @param mixed                 $configuredValue Value set
     * @param array<string, string> $expectedFields  Plan fields expected
     *
     * @return void
     */
    #[DataProvider('unreadableValues')]
    public function testLeavesOutWhatIsNoText(mixed $configuredValue, array $expectedFields): void
    {
        self::assertSame($expectedFields, (new MappingSettings($this->parameters([MappingSettings::PLAN_FIELDS => $configuredValue])))->planFields());
    }

    /**
     * Return values a configuration file can hold by mistake, with the plan fields each one gives.
     *
     * @return iterable<string, array{mixed, array<string, string>}> Configured value and plan fields by case
     */
    public static function unreadableValues(): iterable
    {
        yield 'text' => ['has_paid', []];
        yield 'nothing' => [null, []];
        yield 'mixed list' => [['paid' => 'has_paid', 'free' => 1, 'old' => '', 'other' => ['is_free'], 'new' => 'is_new'], ['paid' => 'has_paid', 'new' => 'is_new']];
    }
}
