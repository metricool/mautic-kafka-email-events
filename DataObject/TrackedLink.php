<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\DataObject;

final class TrackedLink
{
    private const CAMPAIGN_KEY_PREFIX = 'utm_';

    /**
     * A clicked link without anything that could name a person.
     *
     * @param string|null $url  Scheme, host, path and the utm values, null when the link is not a web address
     * @param string|null $host Host, null when the link is not a web address
     */
    private function __construct(
        public readonly ?string $url,
        public readonly ?string $host,
    ) {
    }

    /**
     * Read the link of a tracked redirect. Every query value other than the utm ones is left out, and so are a user name, a password, a port and a fragment.
     *
     * @param string $url Address the redirect leads to
     *
     * @return self The link
     */
    public static function fromUrl(string $url): self
    {
        $parts = parse_url(str_replace('&amp;', '&', $url));
        if (!is_array($parts) || !isset($parts['scheme'], $parts['host'])) {
            return new self(null, null);
        }

        $host       = strtolower($parts['host']);
        $parameters = array_filter(explode('&', $parts['query'] ?? ''), static fn (string $parameter): bool => str_starts_with(strtolower($parameter), self::CAMPAIGN_KEY_PREFIX));
        $query      = [] === $parameters ? '' : '?'.implode('&', $parameters);

        return new self(strtolower($parts['scheme']).'://'.$host.($parts['path'] ?? '').$query, $host);
    }
}
