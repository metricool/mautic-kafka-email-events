<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Tests\Unit;

use Symfony\Contracts\Translation\TranslatorInterface;

final class TranslatorStub implements TranslatorInterface
{
    private const TEXTS = [
        'en_US' => [
            'mautic.email.bounce.reason.bad_email'    => 'Incorrectly formatted email address',
            'mautic.email.bounce.reason.spam'         => 'Marked as spam',
            'mautic.email.bounce.reason.unsubscribed' => 'Contact unsubscribed via email',
            'mautic.email.dnc.unsubscribed'           => 'User unsubscribed.',
        ],
        'es' => [
            'mautic.email.bounce.reason.bad_email' => 'Dirección mal escrita',
            'mautic.email.dnc.unsubscribed'        => 'Usuario dado de baja.',
        ],
    ];

    /**
     * Return Mautic's text in Spanish, the language in use, or in the language asked for.
     *
     * @param string       $id         Key of the text
     * @param array<mixed> $parameters Values for the text, unused
     * @param string|null  $domain     Domain of the text, unused
     * @param string|null  $locale     Language, Spanish when null
     *
     * @return string The text, its key when there is none
     */
    public function trans(string $id, array $parameters = [], ?string $domain = null, ?string $locale = null): string
    {
        return self::TEXTS[$locale ?? $this->getLocale()][$id] ?? $id;
    }

    /**
     * Return the language in use.
     *
     * @return string Spanish
     */
    public function getLocale(): string
    {
        return 'es';
    }
}
