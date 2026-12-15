package skyline.adsb.common.enrich;

import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;

/**
 * Adds country, nearest airport, airline, altitude band and flight phase to an event. Pure Java, so
 * it is unit-tested without Flink; the Flink operator only holds one instance.
 */
public final class Enricher {

    private final ReferenceData ref;
    private final double airportRadiusKm;

    public Enricher(ReferenceData ref) {
        this(ref, AirportIndex.DEFAULT_RADIUS_KM);
    }

    public Enricher(ReferenceData ref, double airportRadiusKm) {
        this.ref = ref;
        this.airportRadiusKm = airportRadiusKm;
    }

    public EnrichedEvent enrich(PositionEvent e) {
        EnrichedEvent out = new EnrichedEvent();
        out.event = e;

        Country country = ref.countries().lookup(e.lat, e.lon);
        out.overWater = country == null;
        if (country != null) {
            out.countryCode = country.code();
            out.countryName = country.name();
        }

        AirportIndex.Nearest near = ref.airports().nearest(e.lat, e.lon, airportRadiusKm);
        if (near != null) {
            out.airportCode = near.airport().code();
            out.airportDistanceKm = near.distanceKm();
        }

        out.airlineIcao = AirlineLookup.icaoPrefix(e.flight);
        Airline airline = ref.airlines().byIcao(out.airlineIcao);
        if (airline != null) {
            out.airlineName = airline.name();
        }

        out.altBand = AltBand.of(e.altBaroFt, e.onGround).tag();
        out.phase = FlightPhase.of(e.baroRateFpm, e.onGround).tag();
        return out;
    }
}
