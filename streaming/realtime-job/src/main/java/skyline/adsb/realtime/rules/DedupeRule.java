package skyline.adsb.realtime.rules;

import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.LastPosition;

/**
 * Second dedupe rule, option B (ADR-0010, DATA_CONTRACTS §1.5).
 *
 * <p>The first rule is exact: an {@code event_id} seen before is a duplicate. This one catches the
 * live-API copies whose {@code event_ts} differs by about 1 ms (so their {@code event_id} differs):
 * same aircraft, <b>exactly</b> the same lat/lon as the last kept event, and {@code event_ts}
 * within {@link #DEFAULT_WINDOW_MS}.
 */
public final class DedupeRule {

    public static final long DEFAULT_WINDOW_MS = 2_000;

    private DedupeRule() {}

    public static boolean isNearDuplicate(LastPosition lastKept, PositionEvent e, long windowMs) {
        return lastKept != null
                && Double.compare(lastKept.lat, e.lat) == 0
                && Double.compare(lastKept.lon, e.lon) == 0
                && Math.abs(e.eventTs - lastKept.eventTs) <= windowMs;
    }
}
