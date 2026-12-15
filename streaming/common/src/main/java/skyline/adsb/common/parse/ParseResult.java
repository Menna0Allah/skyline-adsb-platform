package skyline.adsb.common.parse;

import skyline.adsb.common.model.PositionEvent;

/**
 * Outcome of parsing one raw record: either a valid {@link PositionEvent} or an error that goes to
 * the DLQ together with the original text.
 */
public final class ParseResult {

    private final PositionEvent event;
    private final ErrorReason reason;
    private final String detail;
    private final String hex;
    private final String raw;

    private ParseResult(
            PositionEvent event, ErrorReason reason, String detail, String hex, String raw) {
        this.event = event;
        this.reason = reason;
        this.detail = detail;
        this.hex = hex;
        this.raw = raw;
    }

    static ParseResult ok(PositionEvent event) {
        return new ParseResult(event, null, null, event.hex, null);
    }

    /**
     * An invalid record.
     *
     * @param hex the aircraft address when it could be read (used as the DLQ Kafka key), else null
     */
    public static ParseResult error(ErrorReason reason, String detail, String hex, String raw) {
        return new ParseResult(null, reason, detail, hex, raw);
    }

    public boolean isValid() {
        return event != null;
    }

    /** The event; only when {@link #isValid()}. */
    public PositionEvent event() {
        return event;
    }

    public ErrorReason reason() {
        return reason;
    }

    public String detail() {
        return detail;
    }

    public String hex() {
        return hex;
    }

    public String raw() {
        return raw;
    }

    @Override
    public String toString() {
        return isValid()
                ? "ParseResult{ok " + event + '}'
                : "ParseResult{" + reason.wire() + ": " + detail + '}';
    }
}
