<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use Mautic\LeadBundle\Entity\DoNotContact;
use MauticPlugin\KafkaEmailEventsBundle\DataObject\ContactChange;
use MauticPlugin\KafkaEmailEventsBundle\Event\BounceType;
use MauticPlugin\KafkaEmailEventsBundle\Event\EventName;
use MauticPlugin\KafkaEmailEventsBundle\Event\PropertyKey;
use MauticPlugin\KafkaEmailEventsBundle\Settings\MappingSettings;
use Symfony\Contracts\Translation\TranslatorInterface;

final class DoNotContactCommentReader
{
    public const MAUTIC_LINK = 'mautic_link';

    public const OTHER_REASON = 'other';

    private const COMPLAINT_TYPES = ['abuse', 'auth-failure', 'fraud', 'not-spam', 'other', 'virus', 'unknown'];

    private const BOUNCE_PATTERN = '/^(?<type>HARD|OTHER): (?:AWS: (?<subtype>\w+): )?(?<diagnostic>.*)$/s';

    private const SMTP_STATUS_PATTERN = '/(?<![\d.])[245]\.\d{1,3}\.\d{1,3}(?!\d|\.\d)/';

    private const SOURCE_LANGUAGE = 'en_US';

    /**
     * Tell from a Do Not Contact comment what happened. A comment is never copied, because a bounce can quote the address.
     *
     * @param TranslatorInterface $translator Mautic's translator, for the comments Mautic writes itself
     * @param MappingSettings     $settings   Comments of other plugins that mean a person unsubscribed
     */
    public function __construct(
        private readonly TranslatorInterface $translator,
        private readonly MappingSettings $settings,
    ) {
    }

    /**
     * Return the event a Do Not Contact entry stands for.
     *
     * @param int    $reason  Reason of the entry
     * @param string $comment Comment of the entry
     *
     * @return ContactChange|null The event, null when no email bounced and no person complained or unsubscribed from an email
     */
    public function contactChange(int $reason, string $comment): ?ContactChange
    {
        return match ($reason) {
            DoNotContact::BOUNCED      => $this->bounceChange($comment),
            DoNotContact::UNSUBSCRIBED => $this->complaintChange($comment) ?? $this->unsubscribeChange($comment),
            default                    => null,
        };
    }

    /**
     * Return the bounce a comment tells about.
     *
     * @param string $comment Comment of the entry
     *
     * @return ContactChange The bounce
     */
    private function bounceChange(string $comment): ContactChange
    {
        $type = $this->isMauticComment($comment, 'mautic.email.bounce.reason.bad_email') ? BounceType::InvalidAddress : BounceType::Undetermined;
        if (1 === preg_match(self::BOUNCE_PATTERN, $comment, $parts, PREG_UNMATCHED_AS_NULL)) {
            $type = 'HARD' === $parts['type'] ? BounceType::Hard : BounceType::Undetermined;
        }

        return new ContactChange(EventName::EmailBounced, [
            PropertyKey::BounceType->value    => $type->value,
            PropertyKey::BounceSubtype->value => $parts['subtype'] ?? null,
            PropertyKey::SmtpStatus->value    => 1 === preg_match(self::SMTP_STATUS_PATTERN, $parts['diagnostic'] ?? '', $statusMatches) ? $statusMatches[0] : null,
        ]);
    }

    /**
     * Return the spam complaint a comment tells about.
     *
     * @param string $comment Comment of the entry
     *
     * @return ContactChange|null The complaint, null when the comment is no complaint
     */
    private function complaintChange(string $comment): ?ContactChange
    {
        $isComplaintType = in_array($comment, self::COMPLAINT_TYPES, true);
        if (!$isComplaintType && !$this->isMauticComment($comment, 'mautic.email.bounce.reason.spam')) {
            return null;
        }

        return new ContactChange(EventName::EmailMarkedAsSpam, [PropertyKey::ComplaintType->value => $isComplaintType ? $comment : null]);
    }

    /**
     * Return the unsubscribe a comment tells about.
     *
     * @param string $comment Comment of the entry
     *
     * @return ContactChange|null The unsubscribe, null when no person unsubscribed from an email
     */
    private function unsubscribeChange(string $comment): ?ContactChange
    {
        if ($this->isMauticComment($comment, 'mautic.email.dnc.unsubscribed') || $this->isMauticComment($comment, 'mautic.email.bounce.reason.unsubscribed')) {
            return self::buildUnsubscribeChange(self::MAUTIC_LINK, null);
        }

        foreach ($this->settings->unsubscribeSources() as $configuredComment => $source) {
            $commentStart = (string) $configuredComment;
            if ($comment === $commentStart) {
                return self::buildUnsubscribeChange($source, null);
            }

            if (str_starts_with($comment, $commentStart.' ')) {
                $reasonText = trim(substr($comment, strlen($commentStart)));

                return self::buildUnsubscribeChange($source, $this->settings->unsubscribeReasons()[$reasonText] ?? self::OTHER_REASON);
            }
        }

        return null;
    }

    /**
     * Return an unsubscribe with its source and reason.
     *
     * @param string      $source Where the person unsubscribed
     * @param string|null $reason Why, null when the person gave no reason
     *
     * @return ContactChange The unsubscribe
     */
    private static function buildUnsubscribeChange(string $source, ?string $reason): ContactChange
    {
        return new ContactChange(EventName::EmailUnsubscribed, [
            PropertyKey::UnsubscribeSource->value => $source,
            PropertyKey::UnsubscribeReason->value => $reason,
        ]);
    }

    /**
     * Whether a comment is one of Mautic's own texts, in the language in use or in English.
     *
     * @param string $comment        Comment of the entry
     * @param string $translationKey Key of Mautic's text
     *
     * @return bool True when they are the same
     */
    private function isMauticComment(string $comment, string $translationKey): bool
    {
        return in_array($comment, [$this->translator->trans($translationKey), $this->translator->trans($translationKey, [], null, self::SOURCE_LANGUAGE)], true);
    }
}
