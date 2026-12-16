package skyline.adsb.realtime.rules;

/**
 * HBase row keys (ARCHITECTURE §3.5, DATA_CONTRACTS §9). Pure functions of their inputs, so a
 * restarted job computes exactly the same keys and overwrites rows instead of adding new ones.
 */
public final class RowKeys {

    /** Separates the hex from the reversed start time in {@code adsb:flights}. */
    public static final char FLIGHT_SEPARATOR = '#';

    private RowKeys() {}

    /** {@code adsb:aircraft}: the aircraft's 24-bit address, as in the event. */
    public static String aircraft(String hex) {
        return hex;
    }

    /**
     * {@code adsb:flights}: {@code hex#<Long.MAX_VALUE − startTs>}, the number zero-padded to 19
     * digits. Keys of one aircraft sort by that number as text, so the newest flight comes first
     * and "the last 5 flights" is a prefix scan of 5 rows.
     */
    public static String flight(String hex, long startTs) {
        if (startTs < 0) {
            throw new IllegalArgumentException("startTs must be >= 0: " + startTs);
        }
        return hex + FLIGHT_SEPARATOR + String.format("%019d", Long.MAX_VALUE - startTs);
    }

    /** Prefix of every flight row of one aircraft (for scans). */
    public static String flightPrefix(String hex) {
        return hex + FLIGHT_SEPARATOR;
    }

    /** The start time encoded in a flight row key. */
    public static long flightStartTs(String flightKey) {
        int i = flightKey.lastIndexOf(FLIGHT_SEPARATOR);
        return Long.MAX_VALUE - Long.parseLong(flightKey.substring(i + 1));
    }
}
