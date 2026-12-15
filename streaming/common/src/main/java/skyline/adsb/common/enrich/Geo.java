package skyline.adsb.common.enrich;

/** Small geodesy helpers (spherical Earth, good to ~0.5 %). */
public final class Geo {

    public static final double EARTH_RADIUS_KM = 6371.0088;

    /** Kilometres per degree of latitude. */
    public static final double KM_PER_DEG_LAT = Math.PI * EARTH_RADIUS_KM / 180.0;

    private Geo() {}

    /** Great-circle distance in km (haversine). */
    public static double distanceKm(double lat1, double lon1, double lat2, double lon2) {
        double dLat = Math.toRadians(lat2 - lat1);
        double dLon = Math.toRadians(lon2 - lon1);
        double a =
                Math.sin(dLat / 2) * Math.sin(dLat / 2)
                        + Math.cos(Math.toRadians(lat1))
                                * Math.cos(Math.toRadians(lat2))
                                * Math.sin(dLon / 2)
                                * Math.sin(dLon / 2);
        return 2 * EARTH_RADIUS_KM * Math.asin(Math.min(1.0, Math.sqrt(a)));
    }
}
