package skyline.adsb.realtime.model;

/** Alert types with their fixed severity (ARCHITECTURE §3.3 step 7). */
public enum AlertType {
    SQUAWK_7500("squawk_7500", "critical", "hijack"),
    SQUAWK_7600("squawk_7600", "critical", "radio failure"),
    SQUAWK_7700("squawk_7700", "critical", "general emergency"),
    RAPID_DESCENT("rapid_descent", "warning", "rapid descent"),
    HOLDING("holding", "info", "holding pattern"),
    SIGNAL_LOST("signal_lost", "info", "signal lost over water");

    private final String tag;
    private final String severity;
    private final String label;

    AlertType(String tag, String severity, String label) {
        this.tag = tag;
        this.severity = severity;
        this.label = label;
    }

    public String tag() {
        return tag;
    }

    public String severity() {
        return severity;
    }

    public String label() {
        return label;
    }

    /** The alert type for an emergency squawk, or {@code null} for any other code. */
    public static AlertType forSquawk(String squawk) {
        if (squawk == null) {
            return null;
        }
        switch (squawk) {
            case "7500":
                return SQUAWK_7500;
            case "7600":
                return SQUAWK_7600;
            case "7700":
                return SQUAWK_7700;
            default:
                return null;
        }
    }
}
