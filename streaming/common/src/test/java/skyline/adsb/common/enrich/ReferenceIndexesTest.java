package skyline.adsb.common.enrich;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import skyline.adsb.common.Fixtures;

/** Country, airport and airline lookups on the small hand-made data in test resources. */
class ReferenceIndexesTest {

    private static ReferenceData ref;

    @BeforeAll
    static void load() throws IOException {
        ref = ReferenceData.load(Fixtures.testReferenceData());
    }

    // --- countries --------------------------------------------------------------------------

    @Test
    void loadsPolygonsAndMultiPolygonsAndSkipsOtherGeometry() {
        assertThat(ref.countries().size()).isEqualTo(3);
    }

    @Test
    void pointInCountry() {
        Country egypt = ref.countries().lookup(30.05, 31.24); // Cairo
        assertThat(egypt.code()).isEqualTo("EGY");
        assertThat(egypt.isoA2()).isEqualTo("EG");
        assertThat(egypt.name()).isEqualTo("Egypt");
    }

    @Test
    void overWaterIsNull() {
        assertThat(ref.countries().lookup(33.0, 30.0)).isNull(); // Mediterranean
    }

    @Test
    void multiPolygonPartsAndUnclosedRings() {
        assertThat(ref.countries().lookup(34.88, 33.62).code()).isEqualTo("CYP"); // Larnaca
        assertThat(ref.countries().lookup(36.2, 30.2).code())
                .isEqualTo("CYP"); // 2nd part, open ring
    }

    @Test
    void holesAreNotInside() {
        assertThat(ref.countries().lookup(12.0, 12.0).code()).isEqualTo("HLD");
        assertThat(ref.countries().lookup(15.0, 15.0)).isNull();
    }

    @Test
    void naturalEarthMinus99FallsBackToTheEhCode() {
        assertThat(ref.countries().lookup(12.0, 12.0).isoA2()).isEqualTo("HL");
    }

    @Test
    void borderPointCounts() {
        assertThat(ref.countries().lookup(22.0, 30.0).code()).isEqualTo("EGY");
    }

    @Test
    void emptyGeoJsonIsAnError() {
        assertThatThrownBy(
                        () ->
                                CountryIndex.fromGeoJson(
                                        stream("{\"type\":\"FeatureCollection\",\"features\":[]}")))
                .isInstanceOf(IOException.class);
    }

    // --- airports ---------------------------------------------------------------------------

    @Test
    void onlyLargeAndMediumAirportsWithCoordinates() {
        // HECA, HEBA, LCLK, HEXX; not the small strip, the heliport or the broken row
        assertThat(ref.airports().size()).isEqualTo(4);
    }

    @Test
    void nearestAirportWithinRadius() {
        AirportIndex.Nearest n = ref.airports().nearest(30.10, 31.38);
        assertThat(n.airport().code()).isEqualTo("HECA");
        assertThat(n.airport().iata()).isEqualTo("CAI");
        assertThat(n.airport().isoCountry()).isEqualTo("EG");
        assertThat(n.distanceKm()).isBetween(2.0, 5.0);
    }

    @Test
    void smallAirportsAreIgnoredAndFarPointsHaveNone() {
        // Downtown Cairo: the small strip is right here, HECA is ~16 km away
        assertThat(ref.airports().nearest(30.05, 31.24)).isNull();
        assertThat(ref.airports().nearest(30.05, 31.24, 20.0).airport().code()).isEqualTo("HECA");
    }

    @Test
    void picksTheClosestOfSeveral() {
        // Between HEBA and HECA but much closer to HEBA
        assertThat(ref.airports().nearest(30.9, 29.75, 300).airport().code()).isEqualTo("HEBA");
    }

    @Test
    void gpsCodeIsUsedWhenThereIsNoIcaoCode() {
        AirportIndex.Nearest n = ref.airports().nearest(29.0, 30.0);
        assertThat(n.airport().code()).isEqualTo("HEXX");
        assertThat(n.airport().name()).isEqualTo("Test \"Quoted\", Airfield");
    }

    @Test
    void searchCrossesCellBorders() {
        // HECA lon 31.4056 sits in the cell starting at 31.0; a point just east of 31.5
        // is in the next cell but only ~9 km away.
        assertThat(ref.airports().nearest(30.12, 31.50).airport().code()).isEqualTo("HECA");
    }

    @Test
    void missingColumnIsAnError() {
        assertThatThrownBy(() -> AirportIndex.fromOurAirportsCsv(stream("\"id\",\"name\"\n1,x\n")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("ident");
    }

    // --- airlines ---------------------------------------------------------------------------

    @Test
    void airlineFromCallsign() {
        assertThat(ref.airlines().forCallsign("MSR967").name()).isEqualTo("Egyptair");
        assertThat(ref.airlines().forCallsign("msr967 ").name()).isEqualTo("Egyptair");
    }

    @Test
    void activeRowWinsForADuplicateCode() {
        assertThat(ref.airlines().byIcao("MSR").name()).isEqualTo("Egyptair");
        assertThat(ref.airlines().byIcao("AAA").name()).isEqualTo("Active Second");
    }

    @Test
    void skipsRowsWithoutAValidIcaoCode() {
        // MSR, AAA, QQQ
        assertThat(ref.airlines().size()).isEqualTo(3);
        assertThat(ref.airlines().byIcao("QQQ").name()).isEqualTo("Air \"Quoted\", Inc");
        assertThat(ref.airlines().byIcao("QQQ").country()).isNull();
    }

    @Test
    void registrationsAndShortCallsignsHaveNoAirline() {
        assertThat(AirlineLookup.icaoPrefix("SUGFV")).isNull();
        assertThat(AirlineLookup.icaoPrefix("MS1")).isNull();
        assertThat(AirlineLookup.icaoPrefix(null)).isNull();
        assertThat(AirlineLookup.icaoPrefix("UAE5")).isEqualTo("UAE");
        assertThat(ref.airlines().forCallsign("UAE5")).isNull(); // code not in the test data
    }

    @Test
    void missingFileHasAHelpfulMessage() {
        assertThatThrownBy(() -> ReferenceData.load(Path.of("does-not-exist")))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("make reference-data");
    }

    private static ByteArrayInputStream stream(String s) {
        return new ByteArrayInputStream(s.getBytes(StandardCharsets.UTF_8));
    }
}
