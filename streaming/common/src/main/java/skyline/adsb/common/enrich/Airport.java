package skyline.adsb.common.enrich;

/**
 * An airport from OurAirports.
 *
 * @param code ICAO code (e.g. {@code HECA}); falls back to the OurAirports {@code ident}
 * @param iata IATA code or null
 * @param name airport name
 * @param type {@code large_airport} or {@code medium_airport}
 * @param isoCountry ISO alpha-2 country code
 */
public record Airport(
        String code,
        String iata,
        String name,
        String type,
        String isoCountry,
        double lat,
        double lon) {}
