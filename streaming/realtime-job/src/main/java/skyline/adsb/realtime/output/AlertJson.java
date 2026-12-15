package skyline.adsb.realtime.output;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import skyline.adsb.realtime.model.Alert;

/** The JSON value of an {@code adsb.alerts} record (DATA_CONTRACTS §3.8). */
public final class AlertJson {

    public static final int VERSION = 1;

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private AlertJson() {}

    public static String toJson(Alert a) {
        ObjectNode n = MAPPER.createObjectNode();
        n.put("alert_version", VERSION);
        n.put("alert_id", a.alertId);
        n.put("type", a.type);
        n.put("severity", a.severity);
        n.put("hex", a.hex);
        n.put("flight", a.flight);
        n.put("lat", a.lat);
        n.put("lon", a.lon);
        n.put("alt_ft", a.altFt);
        n.put("squawk", a.squawk);
        n.put("country", a.countryCode);
        n.put("event_ts", a.eventTs);
        n.put("message", a.message);
        try {
            return MAPPER.writeValueAsString(n);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize alert " + a, e);
        }
    }
}
