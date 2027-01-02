<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Event;

enum PropertyKey: string
{
    case Source = 'source';

    case Environment = 'environment';

    case ContractVersion = 'contractVersion';

    case ContactId = 'mauticContactId';

    case EmailId = 'emailId';

    case EmailName = 'emailName';

    case EmailLanguage = 'emailLanguage';

    case EmailCategory = 'emailCategory';

    case SendType = 'sendType';

    case SegmentId = 'segmentId';

    case CampaignId = 'campaignId';

    case CampaignEventId = 'campaignEventId';

    case SendRecordId = 'statId';

    case Plan = 'plan';

    case DeviceType = 'deviceType';

    case LinkUrl = 'linkUrl';

    case LinkHost = 'linkHost';

    case BounceType = 'bounceType';

    case BounceSubtype = 'bounceSubtype';

    case SmtpStatus = 'smtpStatus';

    case ComplaintType = 'complaintType';

    case UnsubscribeSource = 'unsubscribeSource';

    case UnsubscribeReason = 'unsubscribeReason';
}
