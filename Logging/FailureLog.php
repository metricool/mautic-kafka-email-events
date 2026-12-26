<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Logging;

use Psr\Log\LoggerInterface;

final class FailureLog
{
    /**
     * Log the plugin's failures without ever causing one.
     *
     * @param LoggerInterface $logger Mautic's logger
     */
    public function __construct(private readonly LoggerInterface $logger)
    {
    }

    /**
     * Log a failure as an error, and write it to PHP's own error log when the logger fails, for example on a full disk.
     *
     * @param string                    $message Message with placeholders
     * @param array<string, int|string> $context Placeholder values
     *
     * @return void
     */
    public function write(string $message, array $context): void
    {
        try {
            $this->logger->error($message, $context);
        } catch (\Throwable $exception) {
            error_log(sprintf('%s %s The logger failed: %s', $message, json_encode($context, JSON_PARTIAL_OUTPUT_ON_ERROR), $exception->getMessage()));
        }
    }
}
