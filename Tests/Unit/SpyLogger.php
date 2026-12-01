<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Psr\Log\AbstractLogger;

final class SpyLogger extends AbstractLogger
{
    /**
     * Every record logged, in order.
     *
     * @var list<array{level: mixed, message: string, context: array<mixed>}>
     */
    public array $records = [];

    /**
     * Keep the record instead of writing it.
     *
     * @param mixed              $level   Log level
     * @param string|\Stringable $message Message with placeholders
     * @param array<mixed>       $context Placeholder values
     *
     * @return void
     */
    public function log($level, string|\Stringable $message, array $context = []): void
    {
        $this->records[] = ['level' => $level, 'message' => (string) $message, 'context' => $context];
    }

    /**
     * Return the records logged at one level.
     *
     * @param string $level Log level
     *
     * @return list<array{level: mixed, message: string, context: array<mixed>}> Matching records
     */
    public function recordsAt(string $level): array
    {
        return array_values(array_filter($this->records, static fn (array $record): bool => $level === $record['level']));
    }
}
