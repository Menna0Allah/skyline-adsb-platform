package skyline.adsb.common.enrich;

import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * The three reference datasets used for enrichment, loaded from a folder laid out like {@code
 * reference-data/} (see its README and {@code download.sh}).
 */
public final class ReferenceData {

    public static final String COUNTRIES_FILE = "natural-earth/ne_50m_admin_0_countries.geojson";
    public static final String AIRPORTS_FILE = "ourairports/airports.csv";
    public static final String AIRLINES_FILE = "openflights/airlines.dat";

    private final CountryIndex countries;
    private final AirportIndex airports;
    private final AirlineLookup airlines;

    public ReferenceData(CountryIndex countries, AirportIndex airports, AirlineLookup airlines) {
        this.countries = countries;
        this.airports = airports;
        this.airlines = airlines;
    }

    /** Loads all three files from {@code dir}; fails with a clear message when one is missing. */
    public static ReferenceData load(Path dir) throws IOException {
        try (InputStream c = open(dir, COUNTRIES_FILE);
                InputStream a = open(dir, AIRPORTS_FILE);
                InputStream l = open(dir, AIRLINES_FILE)) {
            return new ReferenceData(
                    CountryIndex.fromGeoJson(c),
                    AirportIndex.fromOurAirportsCsv(a),
                    AirlineLookup.fromOpenFlightsDat(l));
        }
    }

    private static InputStream open(Path dir, String file) throws IOException {
        Path p = dir.resolve(file);
        if (!Files.isRegularFile(p)) {
            throw new IOException("Reference file missing: " + p + " (run `make reference-data`)");
        }
        return Files.newInputStream(p);
    }

    public CountryIndex countries() {
        return countries;
    }

    public AirportIndex airports() {
        return airports;
    }

    public AirlineLookup airlines() {
        return airlines;
    }
}
