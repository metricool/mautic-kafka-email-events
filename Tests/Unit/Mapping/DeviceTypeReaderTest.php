<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Mapping;

use MauticPlugin\KafkaEmailEventsBundle\Mapping\DeviceTypeReader;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\DeviceDetectorFactoryStub;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;
use Symfony\Component\HttpFoundation\Request;

final class DeviceTypeReaderTest extends TestCase
{
    /**
     * The device type is the detector's own name, and unknown when there is none.
     *
     * @param array<string, mixed> $serverValues       Server values of the request
     * @param string               $expectedDeviceType Device type expected
     *
     * @return void
     */
    #[DataProvider('requests')]
    public function testReadsTheDeviceType(array $serverValues, string $expectedDeviceType): void
    {
        $reader = new DeviceTypeReader(new DeviceDetectorFactoryStub());

        self::assertSame($expectedDeviceType, $reader->deviceTypeOf(new Request(server: $serverValues)));
    }

    /**
     * Return the server values of requests, with the device type each one gives.
     *
     * @return iterable<string, array{array<string, mixed>, string}> Server values and device type by case
     */
    public static function requests(): iterable
    {
        yield 'browser of a computer' => [['HTTP_USER_AGENT' => 'Mozilla/5.0 (X11; Linux x86_64; rv:140.0) Gecko/20100101 Firefox/140.0'], 'desktop'];
        yield 'phone' => [['HTTP_USER_AGENT' => 'Mozilla/5.0 (iPhone; CPU iPhone OS 18_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148'], 'smartphone'];
        yield 'tablet' => [['HTTP_USER_AGENT' => 'Mozilla/5.0 (iPad; CPU OS 17_5 like Mac OS X) AppleWebKit/605.1.15 (KHTML, like Gecko) Mobile/15E148'], 'tablet'];
        yield 'image proxy of Gmail' => [['HTTP_USER_AGENT' => 'Mozilla/5.0 (Windows NT 5.1; rv:11.0) Gecko Firefox/11.0 (via ggpht.com GoogleImageProxy)'], 'unknown'];
        yield 'mail app that hides the device' => [['HTTP_USER_AGENT' => 'Mozilla/5.0'], 'unknown'];
        yield 'empty user agent' => [['HTTP_USER_AGENT' => ''], 'unknown'];
        yield 'no user agent' => [[], 'unknown'];
    }
}
