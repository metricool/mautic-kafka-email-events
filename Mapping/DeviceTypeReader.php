<?php

declare(strict_types=1);

namespace MauticPlugin\KafkaEmailEventsBundle\Mapping;

use Mautic\LeadBundle\Tracker\Factory\DeviceDetectorFactory\DeviceDetectorFactoryInterface;
use Symfony\Component\HttpFoundation\Request;

final class DeviceTypeReader
{
    public const UNKNOWN = 'unknown';

    /**
     * Read device types with Mautic's own detector, so an event names the same device as Mautic's record of the open.
     *
     * @param DeviceDetectorFactoryInterface $deviceDetectorFactory Makes Mautic's detector for a user agent
     */
    public function __construct(private readonly DeviceDetectorFactoryInterface $deviceDetectorFactory)
    {
    }

    /**
     * Return the type of the device a request came from, such as desktop or smartphone.
     *
     * @param Request $request Request of the mail app or the browser
     *
     * @return string The device type, unknown when the detector finds none
     */
    public function deviceTypeOf(Request $request): string
    {
        $userAgent = $request->server->get('HTTP_USER_AGENT');
        $detector  = $this->deviceDetectorFactory->create(is_string($userAgent) ? $userAgent : '');
        $detector->parse();
        $deviceType = $detector->getDeviceName();

        return '' === $deviceType ? self::UNKNOWN : $deviceType;
    }
}
