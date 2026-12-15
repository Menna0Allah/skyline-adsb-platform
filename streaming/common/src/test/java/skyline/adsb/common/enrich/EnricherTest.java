package skyline.adsb.common.enrich;

import static org.assertj.core.api.Assertions.assertThat;

import java.io.IOException;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import skyline.adsb.common.Fixtures;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;

class EnricherTest {

    private static Enricher enricher;

    @BeforeAll
    static void load() throws IOException {
        enricher = new Enricher(ReferenceData.load(Fixtures.testReferenceData()));
    }

    private static PositionEvent event(double lat, double lon, Integer alt, boolean ground) {
        PositionEvent e = new PositionEvent();
        e.hex = "010246";
        e.flight = "MSR967";
        e.lat = lat;
        e.lon = lon;
        e.altBaroFt = alt;
        e.onGround = ground;
        e.baroRateFpm = ground ? null : -1200;
        return e;
    }

    @Test
    void approachIntoCairo() {
        PositionEvent e = event(30.10, 31.38, 2500, false);
        EnrichedEvent out = enricher.enrich(e);

        assertThat(out.event).isSameAs(e);
        assertThat(out.countryCode).isEqualTo("EGY");
        assertThat(out.countryName).isEqualTo("Egypt");
        assertThat(out.overWater).isFalse();
        assertThat(out.airportCode).isEqualTo("HECA");
        assertThat(out.airportDistanceKm).isBetween(2.0, 5.0);
        assertThat(out.airlineIcao).isEqualTo("MSR");
        assertThat(out.airlineName).isEqualTo("Egyptair");
        assertThat(out.altBand).isEqualTo("lt_10k");
        assertThat(out.phase).isEqualTo("descent");
    }

    @Test
    void cruiseOverTheSea() {
        PositionEvent e = event(33.0, 30.0, 37000, false);
        e.flight = "SUGFV";
        e.baroRateFpm = 0;
        EnrichedEvent out = enricher.enrich(e);

        assertThat(out.countryCode).isNull();
        assertThat(out.overWater).isTrue();
        assertThat(out.airportCode).isNull();
        assertThat(out.airportDistanceKm).isNull();
        assertThat(out.airlineIcao).isNull();
        assertThat(out.airlineName).isNull();
        assertThat(out.altBand).isEqualTo("gt_35k");
        assertThat(out.phase).isEqualTo("level");
    }

    @Test
    void onTheGroundAtLarnaca() {
        EnrichedEvent out = enricher.enrich(event(34.8751, 33.6249, 0, true));
        assertThat(out.countryCode).isEqualTo("CYP");
        assertThat(out.airportCode).isEqualTo("LCLK");
        assertThat(out.airportDistanceKm).isLessThan(0.01);
        assertThat(out.altBand).isEqualTo("ground");
        assertThat(out.phase).isEqualTo("ground");
    }
}
