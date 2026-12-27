<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Event;

enum EventName: string
{
    case EmailSent = 'email_sent';

    case EmailOpened = 'email_opened';

    case EmailLinkClicked = 'email_link_clicked';

    case EmailBounced = 'email_bounced';

    case EmailMarkedAsSpam = 'email_marked_as_spam';

    case EmailUnsubscribed = 'email_unsubscribed';
}
