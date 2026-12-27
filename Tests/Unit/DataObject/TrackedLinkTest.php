<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\DataObject;

use MauticPlugin\KafkaEmailEventsBundle\DataObject\TrackedLink;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\TestCase;

final class TrackedLinkTest extends TestCase
{
    /**
     * A link keeps its scheme, host, path and utm values, and loses everything that could name a person.
     *
     * @param string      $url          Address of the redirect
     * @param string|null $expectedUrl  Address expected in the event
     * @param string|null $expectedHost Host expected in the event
     *
     * @return void
     */
    #[DataProvider('links')]
    public function testKeepsOnlyWhatNamesNobody(string $url, ?string $expectedUrl, ?string $expectedHost): void
    {
        $link = TrackedLink::fromUrl($url);

        self::assertSame($expectedUrl, $link->url);
        self::assertSame($expectedHost, $link->host);
    }

    /**
     * Return redirect addresses with the address and the host an event may carry.
     *
     * @return iterable<string, array{string, string|null, string|null}> Address, expected address and expected host by case
     */
    public static function links(): iterable
    {
        yield 'path only' => ['https://example.com/pricing', 'https://example.com/pricing', 'example.com'];
        yield 'no path' => ['https://example.com', 'https://example.com', 'example.com'];
        yield 'utm values' => ['https://example.com/pricing?utm_source=mautic&utm_campaign=dec-1', 'https://example.com/pricing?utm_source=mautic&utm_campaign=dec-1', 'example.com'];
        yield 'utm between other values' => ['https://example.com/?email=ana@example.com&utm_source=mautic&token=abc', 'https://example.com/?utm_source=mautic', 'example.com'];
        yield 'only other values' => ['https://example.com/a?email=ana@example.com&not_utm_x=1', 'https://example.com/a', 'example.com'];
        yield 'encoded ampersands' => ['https://example.com/?a=1&amp;utm_source=mautic&amp;utm_medium=email', 'https://example.com/?utm_source=mautic&utm_medium=email', 'example.com'];
        yield 'capitals' => ['HTTPS://Example.COM/Pricing?UTM_Source=Mautic', 'https://example.com/Pricing?UTM_Source=Mautic', 'example.com'];
        yield 'user, password, port and fragment' => ['https://ana:secret@example.com:8443/a#ana', 'https://example.com/a', 'example.com'];
        yield 'mail address' => ['mailto:ana@example.com', null, null];
        yield 'phone number' => ['tel:+34600000000', null, null];
        yield 'relative path' => ['/pricing', null, null];
        yield 'not an address' => ['http:///example.com', null, null];
        yield 'empty' => ['', null, null];
    }
}
