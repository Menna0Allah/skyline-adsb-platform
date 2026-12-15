package skyline.adsb.common.model;

/**
 * A {@link PositionEvent} plus the enrichment fields (ARCHITECTURE §3.3 step 5). A Flink POJO.
 *
 * <p>String values are tag-safe ids ({@code alt_band}, {@code phase}) or codes, ready for InfluxDB.
 * Unknown values are {@code null}; the job decides how to tag them.
 */
public class EnrichedEvent {

    public PositionEvent event;

    /** Natural Earth {@code ADM0_A3} code (e.g. {@code EGY}); null over water. */
    public String countryCode;

    public String countryName;

    /** True when no country polygon contains the position. */
    public boolean overWater;

    /** ICAO code of the nearest large/medium airport within 15 km, or null. */
    public String airportCode;

    /** Distance to {@link #airportCode} in km, or null. */
    public Double airportDistanceKm;

    /** ICAO airline prefix of the callsign (e.g. {@code MSR}), even when its name is unknown. */
    public String airlineIcao;

    public String airlineName;

    /** {@link skyline.adsb.common.enrich.AltBand#tag()}. */
    public String altBand;

    /** {@link skyline.adsb.common.enrich.FlightPhase#tag()}. */
    public String phase;

    public EnrichedEvent() {}

    @Override
    public String toString() {
        return "EnrichedEvent{"
                + event
                + ", country="
                + countryCode
                + ", airport="
                + airportCode
                + ", airline="
                + airlineIcao
                + ", altBand="
                + altBand
                + ", phase="
                + phase
                + '}';
    }
}
