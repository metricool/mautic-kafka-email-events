<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Psr\Log\AbstractLogger;

final class FailingLogger extends AbstractLogger
{
    /**
     * Fail as Monolog does on a full disk.
     *
     * @param mixed              $level   Log level
     * @param string|\Stringable $message Message with placeholders
     * @param array<mixed>       $context Placeholder values
     *
     * @return void
     *
     * @throws \UnexpectedValueException Always
     */
    public function log($level, string|\Stringable $message, array $context = []): void
    {
        throw new \UnexpectedValueException('No space left on device');
    }
}
