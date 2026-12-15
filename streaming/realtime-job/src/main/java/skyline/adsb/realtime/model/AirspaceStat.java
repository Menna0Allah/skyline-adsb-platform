package skyline.adsb.realtime.model;

/**
 * Aircraft in one country × altitude band during one sliding window (InfluxDB measurement {@code
 * airspace}). Every aircraft is counted once per window, in the band of its latest position.
 */
public class AirspaceStat {

    /** Country tag for positions over water (no country polygon). */
    public static final String WATER = "water";

    public String country;
    public String altBand;

    /** End of the 1 min window (epoch ms); used as the point's timestamp. */
    public long windowEnd;

    public long aircraftCount;

    /** Mean ground speed of the aircraft with a known speed, or null. */
    public Double avgGsKt;

    public long climbing;
    public long descending;
    public long military;

    public AirspaceStat() {}

    @Override
    public String toString() {
        return "AirspaceStat{"
                + country
                + "/"
                + altBand
                + " @"
                + windowEnd
                + ": "
                + aircraftCount
                + " aircraft}";
    }
}
