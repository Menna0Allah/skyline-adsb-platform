package skyline.adsb.realtime.rules;

import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.FlightSession;

/**
 * Splits one aircraft's reports into flights (ARCHITECTURE §3.5): a new flight starts when the gap
 * since the previous report is longer than the session gap (20 min by default, the same rule as the
 * nightly Spark {@code build_flights}, §3.7). Pure functions on a {@link FlightSession}.
 *
 * <p><b>Origin / destination</b> are best guesses from the enrichment's nearest airport (within 15
 * km): the origin is the airport of the first report if that report is <i>low</i> (on the ground or
 * at most {@value #LOW_ALT_FT} ft); the destination is the airport of the latest low report,
 * cleared whenever the aircraft is above that height. A flight first seen in cruise has no origin;
 * one that is lost in cruise has no destination.
 */
public final class FlightSessionizer {

    public static final int LOW_ALT_FT = 3_000;
    public static final long DEFAULT_GAP_MS = 20 * 60_000L;

    private FlightSessionizer() {}

    /** True if {@code eventTs} belongs to a new flight (the current one has ended). */
    public static boolean gapExceeded(FlightSession f, long eventTs, long gapMs) {
        return eventTs - f.lastTs > gapMs;
    }

    /** A new flight that starts with this report. */
    public static FlightSession start(EnrichedEvent en) {
        PositionEvent e = en.event;
        FlightSession f = new FlightSession();
        f.startTs = e.eventTs;
        f.firstLat = e.lat;
        f.firstLon = e.lon;
        f.origin = isLow(e) ? en.airportCode : null;
        update(f, en);
        return f;
    }

    /** Adds a report (in event-time order) to the flight. */
    public static void update(FlightSession f, EnrichedEvent en) {
        PositionEvent e = en.event;
        f.lastTs = e.eventTs;
        f.lastLat = e.lat;
        f.lastLon = e.lon;
        f.positions++;
        if (e.altBaroFt != null && (f.maxAltFt == null || e.altBaroFt > f.maxAltFt)) {
            f.maxAltFt = e.altBaroFt;
        }
        if (e.flight != null && !e.flight.isBlank()) {
            f.callsign = e.flight.trim();
        }
        if (isLow(e)) {
            if (en.airportCode != null) {
                f.lastLowAirport = en.airportCode;
            }
        } else if (e.altBaroFt != null) {
            f.lastLowAirport = null; // climbed away: the next low airport is the destination
        }
    }

    /** The destination guess (only meaningful once the flight is closed). */
    public static String destination(FlightSession f) {
        return f.lastLowAirport;
    }

    static boolean isLow(PositionEvent e) {
        return e.onGround || (e.altBaroFt != null && e.altBaroFt <= LOW_ALT_FT);
    }
}
