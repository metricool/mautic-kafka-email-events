<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Event;

enum SendType: string
{
    case Segment = 'segment';

    case Campaign = 'campaign';

    case Api = 'api';

    case Form = 'form';

    case Other = 'other';

    /**
     * Return the type of a send from the source Mautic saved with it.
     *
     * @param string|null $source     Source of the send record, such as email or campaign.event
     * @param bool        $hasSegment Whether the send record names a segment
     *
     * @return self Type of the send
     */
    public static function fromSource(?string $source, bool $hasSegment): self
    {
        return match (true) {
            'email' === $source && $hasSegment => self::Segment,
            'campaign.event' === $source       => self::Campaign,
            'api' === $source                  => self::Api,
            'form' === $source                 => self::Form,
            default                            => self::Other,
        };
    }
}
