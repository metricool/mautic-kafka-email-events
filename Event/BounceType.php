<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Event;

enum BounceType: string
{
    case Hard = 'hard';

    case Undetermined = 'undetermined';

    case InvalidAddress = 'invalid_address';
}
