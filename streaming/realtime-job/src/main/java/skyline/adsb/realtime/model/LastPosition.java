package skyline.adsb.realtime.model;

/** The last position kept by dedupe for one aircraft (option B, ADR-0010). */
public class LastPosition {

    public double lat;
    public double lon;
    public long eventTs;

    public LastPosition() {}

    public LastPosition(double lat, double lon, long eventTs) {
        this.lat = lat;
        this.lon = lon;
        this.eventTs = eventTs;
    }
}
