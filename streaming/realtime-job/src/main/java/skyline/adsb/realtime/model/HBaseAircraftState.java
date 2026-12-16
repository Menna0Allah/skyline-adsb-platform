package skyline.adsb.realtime.model;

/**
 * Keyed state of {@link skyline.adsb.realtime.functions.AircraftStateFunction} for one aircraft:
 * the write throttle, the daily counters and the current flight. Flink POJO.
 *
 * <p>Counters are kept here and written as absolute values ({@code positions_today = 812}), never
 * as HBase increments, so a replay after a restart writes the same numbers again (ADR-0011).
 *
 * <p>Cell timestamps: state cells and position counters use the report's event time, alert counters
 * the alert's event time. Each sequence only moves forward (older reports are ignored, alerts of
 * one aircraft arrive in order), and neither depends on how the two inputs interleave, so a replay
 * writes identical versions.
 */
public class HBaseAircraftState {

    /** Event time of the latest report used (older reports are ignored). */
    public long lastTs = Long.MIN_VALUE;

    /** Event time of the last {@code adsb:aircraft} state row (throttle). */
    public long lastStateWriteTs = Long.MIN_VALUE;

    /** UTC day ({@code yyyy-MM-dd}) that {@link #positionsToday} counts. */
    public String day;

    public long positionsToday;

    /** UTC day that {@link #alertsToday} counts. */
    public String alertDay;

    public long alertsToday;
    public String lastAlertType;
    public long lastAlertTs;

    /** The open flight, or null between flights. */
    public FlightSession flight;

    /** Event-time timer that closes {@link #flight} after the session gap; 0 = none. */
    public long gapTimer;

    public HBaseAircraftState() {}
}
