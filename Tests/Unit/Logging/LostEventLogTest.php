<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Logging;

use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Logging\LostEventLog;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\TestCase;
use Symfony\Component\Clock\MockClock;

final class LostEventLogTest extends TestCase
{
    /**
     * The first lost event is logged at once with the place of the error, and never with its message.
     *
     * @return void
     */
    public function testLogsThePlaceOfTheErrorAndNotItsMessage(): void
    {
        $logger    = new SpyLogger();
        $exception = new \RuntimeException('Duplicate entry ana@example.com');

        (new LostEventLog(new FailureLog($logger), new MockClock()))->add($exception);

        self::assertSame([[
            'level'   => 'error',
            'message' => 'Kafka email events: {count} events were not collected, the last one because of {error} in {file}:{line}',
            'context' => ['count' => 1, 'error' => \RuntimeException::class, 'file' => 'LostEventLogTest.php', 'line' => $exception->getLine()],
        ]], $logger->records);
    }

    /**
     * A fault met by every email gives one line a minute, with how many events were lost since the last one.
     *
     * @return void
     */
    public function testLogsAtMostOneLineAMinute(): void
    {
        $logger       = new SpyLogger();
        $clock        = new MockClock('2026-12-01 10:00:00');
        $lostEventLog = new LostEventLog(new FailureLog($logger), $clock);

        $lostEventLog->add(new \RuntimeException());
        $lostEventLog->add(new \RuntimeException());
        $clock->sleep(59);
        $lostEventLog->add(new \RuntimeException());
        $linesInTheFirstMinute = count($logger->records);
        $clock->sleep(1);
        $lostEventLog->add(new \RuntimeException());
        $lostEventLog->add(new \RuntimeException());
        $clock->sleep(60);
        $lostEventLog->add(new \RuntimeException());

        self::assertSame([1, 3, 2], array_map(static fn (array $record): mixed => $record['context']['count'], $logger->records));
        self::assertSame(1, $linesInTheFirstMinute);
    }
}
