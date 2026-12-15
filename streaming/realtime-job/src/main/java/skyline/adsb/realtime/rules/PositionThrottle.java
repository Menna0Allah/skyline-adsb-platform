package skyline.adsb.realtime.rules;

import skyline.adsb.realtime.model.AircraftState;

/**
 * Limits map points ({@code aircraft_position}) to one per aircraft per interval of event time. The
 * map refreshes every 10 s, so writing every report would only cost InfluxDB space.
 */
public final class PositionThrottle {

    public static final long DEFAULT_MIN_INTERVAL_MS = 5_000;

    private PositionThrottle() {}

    public static boolean shouldEmit(AircraftState s, long eventTs, long minIntervalMs) {
        if (s.lastPositionEmitTs == Long.MIN_VALUE
                || eventTs - s.lastPositionEmitTs >= minIntervalMs) {
            s.lastPositionEmitTs = eventTs;
            return true;
        }
        return false;
    }
}
