package skyline.adsb.common.enrich;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Nearest-airport lookup on a lat/lon grid, from the OurAirports {@code airports.csv}.
 *
 * <p>Airports are put into cells of {@link #CELL_DEG} degrees. A lookup only checks the cells
 * around the point that can hold an airport within the search radius, then picks the closest by
 * great-circle distance. Only {@code large_airport} and {@code medium_airport} are loaded
 * (ARCHITECTURE §3.3 step 5).
 */
public final class AirportIndex {

    /** Default search radius (ARCHITECTURE §3.3: nearest airport within 15 km). */
    public static final double DEFAULT_RADIUS_KM = 15.0;

    public static final Set<String> DEFAULT_TYPES = Set.of("large_airport", "medium_airport");

    static final double CELL_DEG = 0.5;

    private final Map<Long, List<Airport>> cells = new HashMap<>();
    private final int size;

    private AirportIndex(List<Airport> airports) {
        for (Airport a : airports) {
            cells.computeIfAbsent(key(row(a.lat()), col(a.lon())), k -> new ArrayList<>()).add(a);
        }
        this.size = airports.size();
    }

    /** Loads large and medium airports. */
    public static AirportIndex fromOurAirportsCsv(InputStream in) throws IOException {
        return fromOurAirportsCsv(in, DEFAULT_TYPES);
    }

    /** Loads airports of the given OurAirports {@code type}s. Columns are found by header name. */
    public static AirportIndex fromOurAirportsCsv(InputStream in, Set<String> types)
            throws IOException {
        BufferedReader reader =
                new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        String header = reader.readLine();
        if (header == null) {
            throw new IOException("airports.csv is empty");
        }
        Map<String, Integer> col = new HashMap<>();
        List<String> names = Csv.split(stripBom(header));
        for (int i = 0; i < names.size(); i++) {
            col.put(names.get(i), i);
        }
        for (String required :
                List.of("ident", "type", "name", "latitude_deg", "longitude_deg", "iso_country")) {
            if (!col.containsKey(required)) {
                throw new IOException("airports.csv has no column '" + required + "'");
            }
        }

        List<Airport> airports = new ArrayList<>();
        String line;
        while ((line = reader.readLine()) != null) {
            if (line.isBlank()) {
                continue;
            }
            List<String> f = Csv.split(line);
            String type = get(f, col, "type");
            if (type == null || !types.contains(type)) {
                continue;
            }
            Double lat = parseDouble(get(f, col, "latitude_deg"));
            Double lon = parseDouble(get(f, col, "longitude_deg"));
            if (lat == null || lon == null) {
                continue;
            }
            String icao = get(f, col, "icao_code");
            String gps = get(f, col, "gps_code");
            String code =
                    icao != null
                            ? icao
                            : (gps != null && gps.length() == 4 ? gps : get(f, col, "ident"));
            airports.add(
                    new Airport(
                            code,
                            get(f, col, "iata_code"),
                            get(f, col, "name"),
                            type,
                            get(f, col, "iso_country"),
                            lat,
                            lon));
        }
        if (airports.isEmpty()) {
            throw new IOException("No airports of types " + types + " in airports.csv");
        }
        return new AirportIndex(airports);
    }

    /** Number of airports loaded. */
    public int size() {
        return size;
    }

    /** The closest airport within {@link #DEFAULT_RADIUS_KM}, or {@code null}. */
    public Nearest nearest(double lat, double lon) {
        return nearest(lat, lon, DEFAULT_RADIUS_KM);
    }

    /** The closest airport within {@code radiusKm}, or {@code null}. */
    public Nearest nearest(double lat, double lon, double radiusKm) {
        int r0 = row(lat);
        int c0 = col(lon);
        int dRows = (int) Math.ceil(radiusKm / Geo.KM_PER_DEG_LAT / CELL_DEG);
        double cosLat = Math.max(0.01, Math.cos(Math.toRadians(Math.min(89.0, Math.abs(lat)))));
        int dCols = (int) Math.ceil(radiusKm / (Geo.KM_PER_DEG_LAT * cosLat) / CELL_DEG);

        Airport best = null;
        double bestKm = Double.MAX_VALUE;
        for (int r = r0 - dRows; r <= r0 + dRows; r++) {
            for (int c = c0 - dCols; c <= c0 + dCols; c++) {
                List<Airport> cell = cells.get(key(r, c));
                if (cell == null) {
                    continue;
                }
                for (Airport a : cell) {
                    double km = Geo.distanceKm(lat, lon, a.lat(), a.lon());
                    if (km <= radiusKm && km < bestKm) {
                        best = a;
                        bestKm = km;
                    }
                }
            }
        }
        return best == null ? null : new Nearest(best, bestKm);
    }

    /** An airport and how far the position is from it. */
    public record Nearest(Airport airport, double distanceKm) {}

    private static int row(double lat) {
        return (int) Math.floor((lat + 90.0) / CELL_DEG);
    }

    private static int col(double lon) {
        // Wrap so cells next to the antimeridian are neighbours.
        int cols = (int) Math.round(360.0 / CELL_DEG);
        return Math.floorMod((int) Math.floor((lon + 180.0) / CELL_DEG), cols);
    }

    private static long key(int row, int col) {
        int cols = (int) Math.round(360.0 / CELL_DEG);
        return (long) row * cols + Math.floorMod(col, cols);
    }

    private static String get(List<String> fields, Map<String, Integer> col, String name) {
        Integer i = col.get(name);
        if (i == null || i >= fields.size()) {
            return null;
        }
        String v = fields.get(i).trim();
        return v.isEmpty() ? null : v;
    }

    private static Double parseDouble(String s) {
        if (s == null) {
            return null;
        }
        try {
            return Double.parseDouble(s);
        } catch (NumberFormatException e) {
            return null;
        }
    }

    private static String stripBom(String s) {
        return s.startsWith("﻿") ? s.substring(1) : s;
    }
}
