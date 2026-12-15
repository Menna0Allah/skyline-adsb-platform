package skyline.adsb.realtime.model;

/**
 * An alert raised by the realtime job (ARCHITECTURE §3.3 step 7). Written to Kafka {@code
 * adsb.alerts} (JSON, DATA_CONTRACTS §3.8) and to InfluxDB measurement {@code alerts}. A Flink
 * POJO.
 */
public class Alert {

    /** sha1 of {@code type|hex|eventTs}: the same alert always gets the same id (idempotent). */
    public String alertId;

    /** {@link AlertType#tag()}, e.g. {@code squawk_7700}. */
    public String type;

    /** {@code critical}, {@code warning} or {@code info}. */
    public String severity;

    public String hex;
    public String flight;
    public double lat;
    public double lon;
    public Integer altFt;
    public String squawk;
    public String countryCode;

    /** Event time the alert refers to (epoch ms). */
    public long eventTs;

    /** One human-readable sentence for the dashboard table. */
    public String message;

    public Alert() {}

    @Override
    public String toString() {
        return "Alert{" + type + ", " + hex + ", " + flight + ", eventTs=" + eventTs + '}';
    }
}
