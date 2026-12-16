package skyline.adsb.realtime.rules;

import java.io.Serializable;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.HBaseAircraftState;
import skyline.adsb.realtime.output.HBaseRows;
import skyline.adsb.sinks.hbase.HBaseRow;

/**
 * What the realtime job writes to HBase for one aircraft, as pure functions on its {@link
 * HBaseAircraftState} (ADR-0011). {@link skyline.adsb.realtime.functions.AircraftStateFunction}
 * only adds Flink state and timers around them.
 *
 * <ul>
 *   <li>Every report: counts {@code positions_today} (UTC day); starts, continues or ends +
 *       restarts the flight session.
 *   <li>{@code adsb:aircraft} state row: at most once per {@code stateIntervalMs} of event time per
 *       aircraft, and always when a flight starts.
 *   <li>{@code adsb:flights} row: when a flight starts, then at most once per {@code
 *       flightUpdateIntervalMs}, and once more (closed) when it ends.
 *   <li>Every alert: alert counters on {@code adsb:aircraft}.
 * </ul>
 *
 * Every value is derived from the reports in event-time order, so replaying the same reports after
 * a restart produces the same rows with the same keys and cell timestamps.
 */
public final class HBaseStateRules implements Serializable {

    private static final long serialVersionUID = 1L;

    private final String aircraftTable;
    private final String flightsTable;
    private final long stateIntervalMs;
    private final long flightUpdateIntervalMs;
    private final long gapMs;

    public HBaseStateRules(
            String aircraftTable,
            String flightsTable,
            long stateIntervalMs,
            long flightUpdateIntervalMs,
            long gapMs) {
        this.aircraftTable = aircraftTable;
        this.flightsTable = flightsTable;
        this.stateIntervalMs = stateIntervalMs;
        this.flightUpdateIntervalMs = flightUpdateIntervalMs;
        this.gapMs = gapMs;
    }

    public long gapMs() {
        return gapMs;
    }

    /**
     * One report. Returns the rows to write, or null if the report is older than the latest one
     * already used for this aircraft (it is ignored).
     */
    public List<HBaseRow> onPosition(HBaseAircraftState s, EnrichedEvent en) {
        PositionEvent e = en.event;
        if (e.eventTs <= s.lastTs) {
            return null;
        }
        List<HBaseRow> rows = new ArrayList<>(3);
        s.lastTs = e.eventTs;

        String day = utcDay(e.eventTs);
        if (!day.equals(s.day)) {
            s.day = day;
            s.positionsToday = 0;
        }
        s.positionsToday++;

        // Flight session. The timer normally closes a flight; this covers a gap seen before it.
        if (s.flight != null && FlightSessionizer.gapExceeded(s.flight, e.eventTs, gapMs)) {
            rows.add(HBaseRows.flight(flightsTable, e.hex, s.flight, true));
            s.flight = null;
        }
        boolean started = s.flight == null;
        if (started) {
            s.flight = FlightSessionizer.start(en);
        } else {
            FlightSessionizer.update(s.flight, en);
        }

        if (started
                || s.lastStateWriteTs == Long.MIN_VALUE
                || e.eventTs - s.lastStateWriteTs >= stateIntervalMs) {
            s.lastStateWriteTs = e.eventTs;
            rows.add(HBaseRows.aircraftState(aircraftTable, en, s));
        }
        if (started
                || s.flight.lastWriteTs == Long.MIN_VALUE
                || e.eventTs - s.flight.lastWriteTs >= flightUpdateIntervalMs) {
            s.flight.lastWriteTs = e.eventTs;
            rows.add(HBaseRows.flight(flightsTable, e.hex, s.flight, false));
        }
        return rows;
    }

    /** One alert for this aircraft: alert counters (UTC day of the alert). */
    public HBaseRow onAlert(HBaseAircraftState s, Alert a) {
        String day = utcDay(a.eventTs);
        if (!day.equals(s.alertDay)) {
            s.alertDay = day;
            s.alertsToday = 0;
        }
        s.alertsToday++;
        s.lastAlertType = a.type;
        s.lastAlertTs = a.eventTs;
        return HBaseRows.alertCounters(aircraftTable, a.hex, s);
    }

    /** The session-gap timer fired: the closed flight row, or null if there is no open flight. */
    public HBaseRow onGap(HBaseAircraftState s, String hex) {
        if (s.flight == null) {
            return null;
        }
        HBaseRow closed = HBaseRows.flight(flightsTable, hex, s.flight, true);
        s.flight = null;
        return closed;
    }

    static String utcDay(long epochMs) {
        return Instant.ofEpochMilli(epochMs).atOffset(ZoneOffset.UTC).toLocalDate().toString();
    }
}
