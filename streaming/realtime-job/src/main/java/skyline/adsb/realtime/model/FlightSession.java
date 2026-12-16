package skyline.adsb.realtime.model;

/**
 * One flight of one aircraft, as tracked by {@link skyline.adsb.realtime.rules.FlightSessionizer}:
 * a run of reports with no gap longer than the session gap (20 min). Flink POJO (keyed state).
 */
public class FlightSession {

    public static final String ACTIVE = "active";
    public static final String CLOSED = "closed";

    /** Event time of the first report; part of the row key, so it never changes. */
    public long startTs;

    public long lastTs;
    public double firstLat;
    public double firstLon;
    public double lastLat;
    public double lastLon;
    public Integer maxAltFt;
    public long positions;

    /** Latest non-null callsign. */
    public String callsign;

    /** Airport of the first report if it was low (on the ground or ≤ 3,000 ft) near one. */
    public String origin;

    /** Airport of the latest low report near one; cleared when the aircraft climbs again. */
    public String lastLowAirport;

    /** Event time of the last flight row written (throttle). */
    public long lastWriteTs = Long.MIN_VALUE;

    public FlightSession() {}

    @Override
    public String toString() {
        return "FlightSession{start="
                + startTs
                + ", last="
                + lastTs
                + ", "
                + origin
                + "→"
                + lastLowAirport
                + ", positions="
                + positions
                + '}';
    }
}
