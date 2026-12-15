package skyline.adsb.common.enrich;

/**
 * Flight phase from the barometric vertical rate (ARCHITECTURE §3.3 step 5): climb above +500 fpm,
 * descent below −500 fpm, otherwise level.
 */
public enum FlightPhase {
    GROUND("ground"),
    CLIMB("climb"),
    DESCENT("descent"),
    LEVEL("level"),
    /** Airborne with no vertical rate. */
    UNKNOWN("unknown");

    /** |rate| above this is a climb or a descent. */
    public static final int THRESHOLD_FPM = 500;

    private final String tag;

    FlightPhase(String tag) {
        this.tag = tag;
    }

    public String tag() {
        return tag;
    }

    public static FlightPhase of(Integer baroRateFpm, boolean onGround) {
        if (onGround) {
            return GROUND;
        }
        if (baroRateFpm == null) {
            return UNKNOWN;
        }
        if (baroRateFpm > THRESHOLD_FPM) {
            return CLIMB;
        }
        if (baroRateFpm < -THRESHOLD_FPM) {
            return DESCENT;
        }
        return LEVEL;
    }
}
