package skyline.adsb.realtime.rules;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HexFormat;
import java.util.List;
import java.util.Locale;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.AircraftState;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.AlertType;

/**
 * Alert rules for one aircraft (ARCHITECTURE §3.3 step 7). Pure Java: the Flink function keeps the
 * {@link AircraftState} and calls {@link #onEvent} for every in-order event.
 *
 * <ul>
 *   <li><b>Emergency squawk</b> 7500 / 7600 / 7700 → critical, once per episode (again if the code
 *       changes to another emergency code).
 *   <li><b>Rapid descent:</b> {@code baro_rate < −5,000 fpm} on {@value #RAPID_DESCENT_REPORTS}
 *       consecutive reports → warning; then a 10 min cooldown per aircraft. (Re-arming as soon as
 *       the rate recovers flooded the alerts: real tracks with jumpy altitudes alternate fast and
 *       normal rates every few seconds, found on the 3.6 YARN run.)
 *   <li><b>Holding pattern:</b> ≥ 360° of turning in one direction within 6 min, in one altitude
 *       band → info; then a 10 min cooldown.
 *   <li><b>Signal lost over water:</b> see {@link #signalLost}; driven by a timer in the function.
 * </ul>
 */
public final class AlertRules {

    public static final int RAPID_DESCENT_FPM = -5_000;
    public static final int RAPID_DESCENT_REPORTS = 2;
    public static final long RAPID_DESCENT_COOLDOWN_MS = 10 * 60_000L;

    public static final double HOLDING_TURN_DEG = 360.0;
    public static final long HOLDING_WINDOW_MS = 6 * 60_000L;
    public static final long HOLDING_COOLDOWN_MS = 10 * 60_000L;

    /** Two reports further apart than this cannot be joined into a turn. */
    public static final long HOLDING_MAX_GAP_MS = 60_000L;

    /** Below this ground speed (taxiing) track changes are ignored. */
    public static final double HOLDING_MIN_GS_KT = 60.0;

    public static final long SIGNAL_LOST_AFTER_MS = 5 * 60_000L;
    public static final int SIGNAL_LOST_MIN_ALT_FT = 10_000;

    private AlertRules() {}

    /** Applies all event-driven rules; updates {@code s}; returns 0..n new alerts. */
    public static List<Alert> onEvent(AircraftState s, EnrichedEvent en) {
        List<Alert> out = new ArrayList<>(1);
        PositionEvent e = en.event;

        // Emergency squawk
        AlertType sq = AlertType.forSquawk(e.squawk);
        if (sq != null && !e.squawk.equals(s.activeSquawk)) {
            s.activeSquawk = e.squawk;
            out.add(alert(sq, en, "squawk " + e.squawk + " (" + sq.label() + ")"));
        } else if (sq == null && e.squawk != null) {
            s.activeSquawk = null;
        }

        // Rapid descent
        if (e.baroRateFpm != null && e.baroRateFpm < RAPID_DESCENT_FPM && !e.onGround) {
            s.rapidReports++;
            if (s.rapidReports >= RAPID_DESCENT_REPORTS && e.eventTs >= s.rapidCooldownUntil) {
                s.rapidCooldownUntil = e.eventTs + RAPID_DESCENT_COOLDOWN_MS;
                out.add(
                        alert(
                                AlertType.RAPID_DESCENT,
                                en,
                                "descending at "
                                        + e.baroRateFpm
                                        + " fpm through "
                                        + e.altBaroFt
                                        + " ft"));
            }
        } else if (e.baroRateFpm != null || e.onGround) {
            s.rapidReports = 0;
        }

        // Holding pattern
        Alert holding = holding(s, en);
        if (holding != null) {
            out.add(holding);
        }
        return out;
    }

    private static Alert holding(AircraftState s, EnrichedEvent en) {
        PositionEvent e = en.event;
        boolean usable =
                !e.onGround && e.trackDeg != null && e.gsKt != null && e.gsKt >= HOLDING_MIN_GS_KT;
        if (!usable || !en.altBand.equals(s.holdBand)) {
            resetHolding(s);
            s.holdBand = usable ? en.altBand : null;
            s.holdLastTrack = usable ? e.trackDeg : null;
            s.holdLastTs = e.eventTs;
            return null;
        }
        if (s.holdLastTrack != null && e.eventTs - s.holdLastTs <= HOLDING_MAX_GAP_MS) {
            append(s, e.eventTs, signedTurn(s.holdLastTrack, e.trackDeg));
        } else {
            resetHolding(s);
        }
        s.holdLastTrack = e.trackDeg;
        s.holdLastTs = e.eventTs;
        dropOlderThan(s, e.eventTs - HOLDING_WINDOW_MS);

        double sum = 0;
        for (double d : s.holdDelta) {
            sum += d;
        }
        if (Math.abs(sum) >= HOLDING_TURN_DEG && e.eventTs >= s.holdCooldownUntil) {
            s.holdCooldownUntil = e.eventTs + HOLDING_COOLDOWN_MS;
            resetHolding(s);
            return alert(
                    AlertType.HOLDING,
                    en,
                    String.format(
                            Locale.ROOT,
                            "%.0f° of %s turns in %d min at %s ft",
                            Math.abs(sum),
                            sum > 0 ? "right" : "left",
                            HOLDING_WINDOW_MS / 60_000,
                            e.altBaroFt));
        }
        return null;
    }

    /**
     * Called when the signal-lost timer fires: an alert if the aircraft was last seen airborne
     * above {@value #SIGNAL_LOST_MIN_ALT_FT} ft over water, else {@code null}.
     */
    public static Alert signalLost(AircraftState s, String hex, long firedAt) {
        boolean airborneHigh =
                !(s.lastOnGroundKnown && s.lastOnGround)
                        && s.lastAltFt != null
                        && s.lastAltFt > SIGNAL_LOST_MIN_ALT_FT;
        if (!airborneHigh || !s.lastOverWater) {
            return null;
        }
        Alert a = new Alert();
        a.type = AlertType.SIGNAL_LOST.tag();
        a.severity = AlertType.SIGNAL_LOST.severity();
        a.hex = hex;
        a.flight = s.lastFlight;
        a.lat = s.lastLat;
        a.lon = s.lastLon;
        a.altFt = s.lastAltFt;
        a.squawk = s.lastSquawk;
        a.countryCode = s.lastCountry;
        a.eventTs = firedAt;
        a.message =
                "no position for "
                        + SIGNAL_LOST_AFTER_MS / 60_000
                        + " min, last seen at "
                        + s.lastAltFt
                        + " ft over water";
        a.alertId = alertId(a.type, hex, firedAt);
        return a;
    }

    /** Turn from {@code from} to {@code to} in degrees, in (−180, 180]; positive = right. */
    public static double signedTurn(double from, double to) {
        double d = ((to - from) % 360 + 540) % 360 - 180;
        return d == -180 ? 180 : d;
    }

    public static String alertId(String type, String hex, long eventTs) {
        try {
            byte[] h =
                    MessageDigest.getInstance("SHA-1")
                            .digest(
                                    (type + "|" + hex + "|" + eventTs)
                                            .getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(h);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException(ex);
        }
    }

    private static Alert alert(AlertType type, EnrichedEvent en, String message) {
        PositionEvent e = en.event;
        Alert a = new Alert();
        a.type = type.tag();
        a.severity = type.severity();
        a.hex = e.hex;
        a.flight = e.flight;
        a.lat = e.lat;
        a.lon = e.lon;
        a.altFt = e.altBaroFt;
        a.squawk = e.squawk;
        a.countryCode = en.countryCode;
        a.eventTs = e.eventTs;
        a.message = message;
        a.alertId = alertId(a.type, a.hex, a.eventTs);
        return a;
    }

    private static void resetHolding(AircraftState s) {
        s.holdTs = new long[0];
        s.holdDelta = new double[0];
    }

    private static void append(AircraftState s, long ts, double delta) {
        int n = s.holdTs.length;
        long[] t = Arrays.copyOf(s.holdTs, n + 1);
        double[] d = Arrays.copyOf(s.holdDelta, n + 1);
        t[n] = ts;
        d[n] = delta;
        s.holdTs = t;
        s.holdDelta = d;
    }

    private static void dropOlderThan(AircraftState s, long minTs) {
        int first = 0;
        while (first < s.holdTs.length && s.holdTs[first] < minTs) {
            first++;
        }
        if (first > 0) {
            s.holdTs = Arrays.copyOfRange(s.holdTs, first, s.holdTs.length);
            s.holdDelta = Arrays.copyOfRange(s.holdDelta, first, s.holdDelta.length);
        }
    }
}
