package skyline.adsb.common.enrich;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

class BandsAndGeoTest {

    @ParameterizedTest
    @CsvSource(
            nullValues = "null",
            value = {
                "0,      true,  ground",
                "5000,   true,  ground",
                "null,   false, unknown",
                "-1500,  false, lt_10k",
                "9999,   false, lt_10k",
                "10000,  false, 10k_25k",
                "24999,  false, 10k_25k",
                "25000,  false, 25k_35k",
                "34999,  false, 25k_35k",
                "35000,  false, gt_35k",
                "60000,  false, gt_35k"
            })
    void altitudeBands(Integer alt, boolean onGround, String tag) {
        assertThat(AltBand.of(alt, onGround).tag()).isEqualTo(tag);
    }

    @ParameterizedTest
    @CsvSource(
            nullValues = "null",
            value = {
                "2000,  true,  ground",
                "null,  false, unknown",
                "501,   false, climb",
                "500,   false, level",
                "0,     false, level",
                "-500,  false, level",
                "-501,  false, descent",
                "-6000, false, descent"
            })
    void flightPhases(Integer rate, boolean onGround, String tag) {
        assertThat(FlightPhase.of(rate, onGround).tag()).isEqualTo(tag);
    }

    @Test
    void oneDegreeOfLatitude() {
        assertThat(Geo.distanceKm(0, 0, 1, 0)).isCloseTo(Geo.KM_PER_DEG_LAT, within(1e-6));
        assertThat(Geo.KM_PER_DEG_LAT).isCloseTo(111.195, within(0.01));
    }

    @Test
    void cairoToLarnacaIsAbout560Km() {
        double km = Geo.distanceKm(30.1219, 31.4056, 34.8751, 33.6249);
        assertThat(km).isBetween(550.0, 575.0);
        assertThat(Geo.distanceKm(34.8751, 33.6249, 30.1219, 31.4056)).isCloseTo(km, within(1e-9));
    }

    @Test
    void samePointIsZero() {
        assertThat(Geo.distanceKm(30, 31, 30, 31)).isZero();
    }

    @Test
    void csvSplitsQuotedFields() {
        assertThat(Csv.split("1,\"a, b\",\"say \"\"hi\"\"\",,\\N"))
                .isEqualTo(List.of("1", "a, b", "say \"hi\"", "", "\\N"));
        assertThat(Csv.split("")).isEqualTo(List.of(""));
    }
}
