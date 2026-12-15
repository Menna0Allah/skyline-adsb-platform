package skyline.adsb.common.enrich;

/**
 * An airline from OpenFlights.
 *
 * @param icao 3-letter ICAO airline designator, e.g. {@code MSR}
 * @param name e.g. {@code Egyptair}
 * @param country country name as written by OpenFlights, or null
 */
public record Airline(String icao, String name, String country) {}
