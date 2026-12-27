<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Settings;

use Mautic\CoreBundle\Helper\CoreParametersHelper;

final class MappingSettings
{
    public const PLAN_FIELDS = 'kafka_email_events_plan_fields';

    public const UNSUBSCRIBE_SOURCES = 'kafka_email_events_unsubscribe_sources';

    public const UNSUBSCRIBE_REASONS = 'kafka_email_events_unsubscribe_reasons';

    /**
     * Read the settings that translate this Mautic's own contact fields and comments.
     *
     * @param CoreParametersHelper $parameters Mautic's configuration values
     */
    public function __construct(private readonly CoreParametersHelper $parameters)
    {
    }

    /**
     * Return the yes or no contact field that marks each plan. The first field that says yes names the contact's plan.
     *
     * @return array<string, string> Contact field aliases by plan name
     */
    public function planFields(): array
    {
        return $this->texts(self::PLAN_FIELDS);
    }

    /**
     * Return the Do Not Contact comments that mean a person unsubscribed from an email, besides Mautic's own.
     *
     * @return array<string, string> Unsubscribe sources by the start of the comment
     */
    public function unsubscribeSources(): array
    {
        return $this->texts(self::UNSUBSCRIBE_SOURCES);
    }

    /**
     * Return the reason each text behind such a comment stands for.
     *
     * @return array<string, string> Unsubscribe reasons by the text after the start of the comment
     */
    public function unsubscribeReasons(): array
    {
        return $this->texts(self::UNSUBSCRIBE_REASONS);
    }

    /**
     * Return a configuration value as texts by name, without the entries that are not text.
     *
     * @param string $name Parameter name
     *
     * @return array<string, string> The texts
     */
    private function texts(string $name): array
    {
        $values = $this->parameters->get($name, []);
        $texts  = [];
        foreach (is_array($values) ? $values : [] as $key => $value) {
            if (is_string($value) && '' !== $value) {
                $texts[(string) $key] = $value;
            }
        }

        return $texts;
    }
}
