package skyline.adsb.common.enrich;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.InputStream;
import java.util.ArrayList;
import java.util.List;
import org.locationtech.jts.geom.Coordinate;
import org.locationtech.jts.geom.Geometry;
import org.locationtech.jts.geom.GeometryFactory;
import org.locationtech.jts.geom.LinearRing;
import org.locationtech.jts.geom.Point;
import org.locationtech.jts.geom.Polygon;
import org.locationtech.jts.geom.prep.PreparedGeometry;
import org.locationtech.jts.geom.prep.PreparedGeometryFactory;
import org.locationtech.jts.index.strtree.STRtree;

/**
 * Point-in-polygon lookup of the country under a position, from Natural Earth admin-0 GeoJSON.
 *
 * <p>An R-tree (JTS {@link STRtree}) finds the few countries whose bounding box contains the point;
 * a prepared geometry then answers "is the point inside" quickly. Admin-0 polygons cover land only,
 * so {@code null} means the position is over water.
 */
public final class CountryIndex {

    private static final GeometryFactory GEOMETRY = new GeometryFactory();

    private record Entry(Country country, PreparedGeometry shape) {}

    private final STRtree tree = new STRtree();
    private final int size;

    private CountryIndex(List<Entry> entries) {
        for (Entry e : entries) {
            tree.insert(e.shape().getGeometry().getEnvelopeInternal(), e);
        }
        tree.build();
        this.size = entries.size();
    }

    /** Reads a GeoJSON FeatureCollection with Polygon / MultiPolygon features. */
    public static CountryIndex fromGeoJson(InputStream in) throws IOException {
        JsonNode root = new ObjectMapper().readTree(in);
        List<Entry> entries = new ArrayList<>();
        for (JsonNode feature : root.path("features")) {
            Geometry geometry = toGeometry(feature.path("geometry"));
            if (geometry == null || geometry.isEmpty()) {
                continue;
            }
            JsonNode p = feature.path("properties");
            String code = firstValid(p, "ADM0_A3", "ISO_A3_EH", "ISO_A3");
            if (code == null) {
                continue;
            }
            Country country =
                    new Country(
                            code,
                            firstValid(p, "ISO_A2_EH", "ISO_A2"),
                            firstValid(p, "NAME", "NAME_LONG", "ADMIN"));
            entries.add(new Entry(country, PreparedGeometryFactory.prepare(geometry)));
        }
        if (entries.isEmpty()) {
            throw new IOException("No country polygons found in the GeoJSON");
        }
        return new CountryIndex(entries);
    }

    /** Number of countries loaded. */
    public int size() {
        return size;
    }

    /** The country containing the point, or {@code null} over water. */
    public Country lookup(double lat, double lon) {
        Point point = GEOMETRY.createPoint(new Coordinate(lon, lat));
        @SuppressWarnings("unchecked")
        List<Entry> candidates = tree.query(point.getEnvelopeInternal());
        for (Entry e : candidates) {
            if (e.shape().covers(point)) {
                return e.country();
            }
        }
        return null;
    }

    private static Geometry toGeometry(JsonNode g) {
        JsonNode coords = g.path("coordinates");
        switch (g.path("type").asText()) {
            case "Polygon":
                return polygon(coords);
            case "MultiPolygon":
                List<Polygon> parts = new ArrayList<>();
                for (JsonNode poly : coords) {
                    Polygon p = polygon(poly);
                    if (p != null) {
                        parts.add(p);
                    }
                }
                return GEOMETRY.createMultiPolygon(parts.toArray(new Polygon[0]));
            default:
                return null;
        }
    }

    private static Polygon polygon(JsonNode rings) {
        if (rings.size() == 0) {
            return null;
        }
        LinearRing shell = ring(rings.get(0));
        LinearRing[] holes = new LinearRing[rings.size() - 1];
        for (int i = 1; i < rings.size(); i++) {
            holes[i - 1] = ring(rings.get(i));
        }
        return GEOMETRY.createPolygon(shell, holes);
    }

    private static LinearRing ring(JsonNode points) {
        List<Coordinate> cs = new ArrayList<>(points.size() + 1);
        for (JsonNode pt : points) {
            cs.add(new Coordinate(pt.get(0).asDouble(), pt.get(1).asDouble()));
        }
        if (!cs.isEmpty() && !cs.get(0).equals2D(cs.get(cs.size() - 1))) {
            cs.add(new Coordinate(cs.get(0)));
        }
        return GEOMETRY.createLinearRing(cs.toArray(new Coordinate[0]));
    }

    /** First property that is a real value (Natural Earth uses "-99" for "none"). */
    private static String firstValid(JsonNode props, String... names) {
        for (String n : names) {
            String v = props.path(n).asText(null);
            if (v != null && !v.isBlank() && !v.equals("-99")) {
                return v;
            }
        }
        return null;
    }
}
