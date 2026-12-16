package skyline.adsb.realtime.output;

import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.FlightSession;
import skyline.adsb.realtime.model.HBaseAircraftState;
import skyline.adsb.realtime.rules.FlightSessionizer;
import skyline.adsb.realtime.rules.RowKeys;
import skyline.adsb.sinks.hbase.HBaseRow;

/**
 * The HBase rows of the realtime job (DATA_CONTRACTS §9): column names live here only. Values are
 * text; a null value is left out, so the cell keeps its previous value.
 */
public final class HBaseRows {

    public static final String STATE = "s";
    public static final String COUNTERS = "c";
    public static final String FLIGHT = "f";

    private HBaseRows() {}

    /** {@code adsb:aircraft}: latest state (family s) + position counters (family c). */
    public static HBaseRow aircraftState(String table, EnrichedEvent en, HBaseAircraftState s) {
        PositionEvent e = en.event;
        return new HBaseRow(table, RowKeys.aircraft(e.hex), e.eventTs)
                .cell(STATE, "lat", e.lat)
                .cell(STATE, "lon", e.lon)
                .cell(STATE, "alt_ft", e.altBaroFt)
                .cell(STATE, "alt_band", en.altBand)
                .cell(STATE, "gs_kt", e.gsKt)
                .cell(STATE, "track_deg", e.trackDeg)
                .cell(STATE, "baro_rate_fpm", e.baroRateFpm)
                .cell(STATE, "on_ground", e.onGround)
                .cell(STATE, "callsign", e.flight == null ? null : e.flight.trim())
                .cell(STATE, "squawk", e.squawk)
                .cell(STATE, "registration", e.registration)
                .cell(STATE, "aircraft_type", e.aircraftType)
                .cell(STATE, "airline", en.airlineIcao)
                .cell(STATE, "country", en.countryCode)
                .cell(STATE, "phase", en.phase)
                .cell(STATE, "source", e.source)
                .cell(STATE, "last_ts", e.eventTs)
                .cell(STATE, "flight_start_ts", s.flight == null ? null : s.flight.startTs)
                .cell(COUNTERS, "day", s.day)
                .cell(COUNTERS, "positions_today", s.positionsToday);
    }

    /** {@code adsb:aircraft}: alert counters only (family c), at the alert's event time. */
    public static HBaseRow alertCounters(String table, String hex, HBaseAircraftState s) {
        return new HBaseRow(table, RowKeys.aircraft(hex), s.lastAlertTs)
                .cell(COUNTERS, "alert_day", s.alertDay)
                .cell(COUNTERS, "alerts_today", s.alertsToday)
                .cell(COUNTERS, "last_alert_type", s.lastAlertType)
                .cell(COUNTERS, "last_alert_ts", s.lastAlertTs);
    }

    /**
     * {@code adsb:flights}: the whole flight, with {@code status} active or closed. The cell
     * timestamp is the flight's latest report ({@code +1} when closing, so the closed version is
     * always the newest one).
     */
    public static HBaseRow flight(String table, String hex, FlightSession f, boolean closed) {
        return new HBaseRow(table, RowKeys.flight(hex, f.startTs), closed ? f.lastTs + 1 : f.lastTs)
                .cell(FLIGHT, "hex", hex)
                .cell(FLIGHT, "status", closed ? FlightSession.CLOSED : FlightSession.ACTIVE)
                .cell(FLIGHT, "start_ts", f.startTs)
                .cell(FLIGHT, "end_ts", f.lastTs)
                .cell(FLIGHT, "duration_s", (f.lastTs - f.startTs) / 1000)
                .cell(FLIGHT, "callsign", f.callsign)
                .cell(FLIGHT, "origin", f.origin)
                .cell(FLIGHT, "destination", closed ? FlightSessionizer.destination(f) : null)
                .cell(FLIGHT, "max_alt_ft", f.maxAltFt)
                .cell(FLIGHT, "positions", f.positions)
                .cell(FLIGHT, "first_lat", f.firstLat)
                .cell(FLIGHT, "first_lon", f.firstLon)
                .cell(FLIGHT, "last_lat", f.lastLat)
                .cell(FLIGHT, "last_lon", f.lastLon);
    }
}
