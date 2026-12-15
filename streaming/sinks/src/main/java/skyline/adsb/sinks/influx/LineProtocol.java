package skyline.adsb.sinks.influx;

import java.math.BigDecimal;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.TreeMap;

/**
 * Builds one InfluxDB line-protocol point, e.g.
 *
 * <pre>airspace,alt_band=gt_35k,country=EGY aircraft_count=12i,avg_gs_kt=431.5 1797300000000</pre>
 *
 * <p>Tags are sorted by key (what InfluxDB recommends). Null or empty tag values and null / NaN /
 * infinite field values are left out. Timestamps are epoch milliseconds (the sink writes with
 * precision {@code ms}). Escaping follows the InfluxDB 2.x line-protocol reference.
 */
public final class LineProtocol {

    private final String measurement;
    private final Map<String, String> tags = new TreeMap<>();
    private final Map<String, String> fields = new LinkedHashMap<>();
    private Long timestampMs;

    private LineProtocol(String measurement) {
        if (measurement == null || measurement.isEmpty()) {
            throw new IllegalArgumentException("measurement is required");
        }
        this.measurement = measurement;
    }

    public static LineProtocol measurement(String name) {
        return new LineProtocol(name);
    }

    public LineProtocol tag(String key, String value) {
        if (value != null && !value.isEmpty()) {
            tags.put(key, value);
        }
        return this;
    }

    /** Integer field ({@code 12i}). */
    public LineProtocol field(String key, Long value) {
        if (value != null) {
            fields.put(key, value + "i");
        }
        return this;
    }

    /** Integer field ({@code 12i}). */
    public LineProtocol field(String key, Integer value) {
        return field(key, value == null ? null : value.longValue());
    }

    /** Float field; written without exponent ({@code 431.5}). */
    public LineProtocol field(String key, Double value) {
        if (value != null && !value.isNaN() && !value.isInfinite()) {
            fields.put(key, BigDecimal.valueOf(value).stripTrailingZeros().toPlainString());
        }
        return this;
    }

    public LineProtocol field(String key, Boolean value) {
        if (value != null) {
            fields.put(key, value.toString());
        }
        return this;
    }

    /** String field, quoted and escaped. */
    public LineProtocol field(String key, String value) {
        if (value != null) {
            fields.put(key, '"' + value.replace("\\", "\\\\").replace("\"", "\\\"") + '"');
        }
        return this;
    }

    public LineProtocol timestampMs(long epochMs) {
        this.timestampMs = epochMs;
        return this;
    }

    /** True when at least one field was set (a point needs one). */
    public boolean hasFields() {
        return !fields.isEmpty();
    }

    /** The line; throws when there is no field. */
    public String build() {
        if (fields.isEmpty()) {
            throw new IllegalStateException("A point needs at least one field: " + measurement);
        }
        StringBuilder sb = new StringBuilder(128);
        sb.append(escapeMeasurement(measurement));
        for (Map.Entry<String, String> t : tags.entrySet()) {
            sb.append(',')
                    .append(escapeKey(t.getKey()))
                    .append('=')
                    .append(escapeKey(t.getValue()));
        }
        char sep = ' ';
        for (Map.Entry<String, String> f : fields.entrySet()) {
            sb.append(sep).append(escapeKey(f.getKey())).append('=').append(f.getValue());
            sep = ',';
        }
        if (timestampMs != null) {
            sb.append(' ').append(timestampMs);
        }
        return sb.toString();
    }

    @Override
    public String toString() {
        return hasFields() ? build() : measurement + " (no fields)";
    }

    private static String escapeMeasurement(String s) {
        return s.replace(",", "\\,").replace(" ", "\\ ");
    }

    /** Tag keys, tag values and field keys. */
    private static String escapeKey(String s) {
        return s.replace(",", "\\,").replace("=", "\\=").replace(" ", "\\ ");
    }
}
