package skyline.adsb.realtime.model;

/**
 * Per-aircraft state of the alert, movement and position rules (keyed by hex). A Flink POJO with
 * primitive arrays only, so Flink serializes it without Kryo.
 */
public class AircraftState {

    /** Event time of the latest in-order event; older events do not update the rules. */
    public long lastTs = Long.MIN_VALUE;

    // --- last known values (signal-lost alert) ---
    public double lastLat;
    public double lastLon;
    public Integer lastAltFt;
    public boolean lastOnGroundKnown;
    public boolean lastOnGround;
    public boolean lastOverWater;
    public String lastFlight;
    public String lastSquawk;
    public String lastCountry;
    public String lastAirport;

    /** Timestamp of the pending signal-lost timer (0 = none). */
    public long lostTimer;

    // --- emergency squawk ---
    /** The emergency squawk already alerted, or null. */
    public String activeSquawk;

    // --- rapid descent ---
    public int rapidReports;

    /** No new rapid-descent alert before this event time (epoch ms). */
    public long rapidCooldownUntil;

    // --- holding pattern ---
    public String holdBand;
    public Double holdLastTrack;
    public long holdLastTs;
    public long[] holdTs = new long[0];
    public double[] holdDelta = new double[0];
    public long holdCooldownUntil;

    // --- map positions ---
    public long lastPositionEmitTs = Long.MIN_VALUE;

    public AircraftState() {}
}
