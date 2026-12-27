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

        self::assertSame([1, 3, 2], self::loggedCounts($logger));
        self::assertSame(1, $linesInTheFirstMinute);
    }

    /**
     * One error can lose many events, and each of them counts.
     *
     * @return void
     */
    public function testCountsEveryEventOfOneError(): void
    {
        $logger       = new SpyLogger();
        $clock        = new MockClock('2026-12-01 10:00:00');
        $lostEventLog = new LostEventLog(new FailureLog($logger), $clock);

        $lostEventLog->add(new \RuntimeException(), 500);
        $lostEventLog->add(new \RuntimeException(), 500);
        $clock->sleep(60);
        $lostEventLog->add(new \RuntimeException(), 20);

        self::assertSame([500, 520], self::loggedCounts($logger));
    }

    /**
     * The events lost since the last line can be logged before the minute is over, with the last error, and the next minute starts there.
     *
     * @return void
     */
    public function testLogsTheRestOnRequest(): void
    {
        $logger       = new SpyLogger();
        $clock        = new MockClock('2026-12-01 10:00:00');
        $lostEventLog = new LostEventLog(new FailureLog($logger), $clock);

        $lostEventLog->writeLostCount();
        $lostEventLog->add(new \RuntimeException());
        $lostEventLog->writeLostCount();
        $lostEventLog->add(new \RuntimeException());
        $lostEventLog->add(new \LogicException());
        $clock->sleep(30);
        $lostEventLog->writeLostCount();
        $lostEventLog->writeLostCount();
        $clock->sleep(59);
        $lostEventLog->add(new \RuntimeException());

        self::assertSame([1, 2], self::loggedCounts($logger));
        self::assertSame(\LogicException::class, $logger->records[1]['context']['error']);
    }

    /**
     * Return how many lost events each line counts.
     *
     * @param SpyLogger $logger Logger that kept the lines
     *
     * @return list<mixed> The counts
     */
    private static function loggedCounts(SpyLogger $logger): array
    {
        return array_map(static fn (array $record): mixed => $record['context']['count'], $logger->records);
    }
}
