package skyline.adsb.common.parse;

import java.util.Locale;

/** Why an event went to the DLQ ({@code error_reason}, DATA_CONTRACTS §3.7). */
public enum ErrorReason {
    /** The line is not a JSON object. */
    PARSE_ERROR,
    /** Valid JSON, but it breaks the event schema v1. */
    SCHEMA_VIOLATION,
    /** {@code event_ts} outside {@code [now − 2 h, now + 5 min]} (runtime rule). */
    OUT_OF_TIME_WINDOW,
    /** No usable position. */
    NO_POSITION;

    /** Wire value, e.g. {@code schema_violation}. */
    public String wire() {
        return name().toLowerCase(Locale.ROOT);
    }
}
