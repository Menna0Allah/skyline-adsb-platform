package skyline.adsb.realtime.model;

/** A take-off or landing at an airport (InfluxDB measurement {@code airport_movements}). */
public class Movement {

    public static final String ARRIVAL = "arrival";
    public static final String DEPARTURE = "departure";

    public String airportCode;

    /** {@link #ARRIVAL} or {@link #DEPARTURE}. */
    public String direction;

    public String hex;
    public String flight;
    public long eventTs;

    public Movement() {}

    public Movement(String airportCode, String direction, String hex, String flight, long eventTs) {
        this.airportCode = airportCode;
        this.direction = direction;
        this.hex = hex;
        this.flight = flight;
        this.eventTs = eventTs;
    }

    @Override
    public String toString() {
        return "Movement{" + direction + " " + airportCode + ", " + hex + ", " + eventTs + '}';
    }
}
