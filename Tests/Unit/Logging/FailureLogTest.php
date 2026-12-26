<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\Logging;

use MauticPlugin\KafkaEmailEventsBundle\Logging\FailureLog;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\FailingLogger;
use MauticPlugin\KafkaEmailEventsBundle\Tests\Unit\SpyLogger;
use PHPUnit\Framework\TestCase;
use Psr\Log\LogLevel;

final class FailureLogTest extends TestCase
{
    /**
     * A failure goes to the logger as an error, and PHP's own error log stays empty.
     *
     * @return void
     */
    public function testFailureGoesToTheLogger(): void
    {
        $logger = new SpyLogger();

        $phpErrorLog = $this->phpErrorLogDuring(static fn () => (new FailureLog($logger))->write('Batch of {count} dropped', ['count' => 2]));

        self::assertSame([['level' => LogLevel::ERROR, 'message' => 'Batch of {count} dropped', 'context' => ['count' => 2]]], $logger->records);
        self::assertSame('', $phpErrorLog);
    }

    /**
     * When the logger fails, the failure and the logger's own reason go to PHP's error log, and nothing is thrown.
     *
     * @return void
     */
    public function testFailureGoesToPhpsErrorLogWhenTheLoggerFails(): void
    {
        $phpErrorLog = $this->phpErrorLogDuring(static fn () => (new FailureLog(new FailingLogger()))->write('Batch of {count} dropped', ['count' => 2]));

        self::assertStringContainsString('Batch of {count} dropped {"count":2} The logger failed: No space left on device', $phpErrorLog);
    }

    /**
     * A value that is no valid text still gives a line in PHP's error log.
     *
     * @return void
     */
    public function testInvalidTextStillGivesALine(): void
    {
        $phpErrorLog = $this->phpErrorLogDuring(static fn () => (new FailureLog(new FailingLogger()))->write('Failed: {error}', ['error' => "\xff", 'count' => 2]));

        self::assertStringContainsString('Failed: {error} {"error":null,"count":2} The logger failed: No space left on device', $phpErrorLog);
    }

    /**
     * Return what a call writes to PHP's error log.
     *
     * @param \Closure $call Call to run
     *
     * @return string Lines written, empty when there are none
     */
    private function phpErrorLogDuring(\Closure $call): string
    {
        $file = tempnam(sys_get_temp_dir(), 'failure-log');
        self::assertIsString($file);
        $configuredErrorLog = ini_set('error_log', $file);

        try {
            $call();

            return (string) file_get_contents($file);
        } finally {
            ini_set('error_log', (string) $configuredErrorLog);
            unlink($file);
        }
    }
}
