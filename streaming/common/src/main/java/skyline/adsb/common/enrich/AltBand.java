package skyline.adsb.common.enrich;

/**
 * Altitude band of a position (ARCHITECTURE §3.3 step 5). The {@link #tag()} values are used as
 * InfluxDB tag values and Grafana colors, so they avoid characters such as {@code <} and {@code >}.
 */
public enum AltBand {
    GROUND("ground"),
    /** Below 10,000 ft. */
    BELOW_10K("lt_10k"),
    /** 10,000 – 24,999 ft. */
    FROM_10K_TO_25K("10k_25k"),
    /** 25,000 – 34,999 ft. */
    FROM_25K_TO_35K("25k_35k"),
    /** 35,000 ft and above. */
    ABOVE_35K("gt_35k"),
    /** Airborne with no barometric altitude. */
    UNKNOWN("unknown");

    private final String tag;

    AltBand(String tag) {
        this.tag = tag;
    }

    public String tag() {
        return tag;
    }

    public static AltBand of(Integer altBaroFt, boolean onGround) {
        if (onGround) {
            return GROUND;
        }
        if (altBaroFt == null) {
            return UNKNOWN;
        }
        if (altBaroFt < 10_000) {
            return BELOW_10K;
        }
        if (altBaroFt < 25_000) {
            return FROM_10K_TO_25K;
        }
        if (altBaroFt < 35_000) {
            return FROM_25K_TO_35K;
        }
        return ABOVE_35K;
    }
}
