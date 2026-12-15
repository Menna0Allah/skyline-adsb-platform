package skyline.adsb.realtime.model;

/** A record for {@code adsb.positions.dlq}: Kafka key (hex or null) and the JSON envelope. */
public class DlqMessage {

    public String key;
    public String json;

    public DlqMessage() {}

    public DlqMessage(String key, String json) {
        this.key = key;
        this.json = json;
    }
}
