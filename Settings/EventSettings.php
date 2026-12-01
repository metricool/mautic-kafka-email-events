<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Settings;

use Mautic\CoreBundle\Helper\CoreParametersHelper;

final class EventSettings
{
    public const ENABLED = 'kafka_email_events_enabled';

    public const ENVIRONMENT = 'kafka_email_events_environment';

    public const BATCH_SIZE = 'kafka_email_events_batch_size';

    public const BATCH_MAX_AGE_SECONDS = 'kafka_email_events_batch_max_age_seconds';

    public const USER_ID_FIELD = 'kafka_email_events_user_id_field';

    /**
     * Read the event settings from Mautic's configuration.
     *
     * @param CoreParametersHelper $parameters Mautic's configuration values
     */
    public function __construct(private readonly CoreParametersHelper $parameters)
    {
    }

    /**
     * Whether events are collected: the switch is on and an environment is named, since every event id carries it.
     *
     * @return bool True when events are collected
     */
    public function isEnabled(): bool
    {
        return (bool) $this->parameters->get(self::ENABLED, false) && '' !== $this->environment();
    }

    /**
     * Return the environment name that goes into every event id and event, such as production.
     *
     * @return string Environment name, empty when not set
     */
    public function environment(): string
    {
        return trim($this->stringValue(self::ENVIRONMENT));
    }

    /**
     * Return how many events go into one queue message.
     *
     * @return int Batch size, at least 1
     */
    public function batchSize(): int
    {
        return max(1, $this->intValue(self::BATCH_SIZE, 500));
    }

    /**
     * Return how long the oldest buffered event may wait before its batch is queued.
     *
     * @return int Seconds, at least 1
     */
    public function batchMaxAgeSeconds(): int
    {
        return max(1, $this->intValue(self::BATCH_MAX_AGE_SECONDS, 10));
    }

    /**
     * Return the alias of the contact field that holds the application's user id.
     *
     * @return string Field alias, empty when no field is set
     */
    public function userIdField(): string
    {
        return trim($this->stringValue(self::USER_ID_FIELD));
    }

    /**
     * Return a configuration value as a string.
     *
     * @param string $name Parameter name
     *
     * @return string The value, empty when it is not a scalar
     */
    private function stringValue(string $name): string
    {
        $value = $this->parameters->get($name, '');

        return is_scalar($value) ? (string) $value : '';
    }

    /**
     * Return a configuration value as an integer.
     *
     * @param string $name    Parameter name
     * @param int    $default Value used when the parameter is not numeric
     *
     * @return int The value
     */
    private function intValue(string $name, int $default): int
    {
        $value = $this->parameters->get($name, $default);

        return is_numeric($value) ? (int) $value : $default;
    }
}
