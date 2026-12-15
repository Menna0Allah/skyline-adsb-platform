package skyline.adsb.common.enrich;

import static org.assertj.core.api.Assertions.assertThat;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import skyline.adsb.common.Fixtures;

/**
 * Checks the loaders against the real downloads in {@code reference-data/}. Skipped when they are
 * not there (fresh clone, CI): run {@code make reference-data} first.
 */
class RealReferenceDataTest {

    private static ReferenceData ref;

    @BeforeAll
    static void load() throws Exception {
        Path dir = Fixtures.realReferenceData();
        assumeTrue(
                Files.isRegularFile(dir.resolve(ReferenceData.COUNTRIES_FILE))
                        && Files.isRegularFile(dir.resolve(ReferenceData.AIRPORTS_FILE))
                        && Files.isRegularFile(dir.resolve(ReferenceData.AIRLINES_FILE)),
                "reference-data not downloaded (make reference-data)");
        ref = ReferenceData.load(dir);
    }

    @Test
    void sizesLookRight() {
        assertThat(ref.countries().size()).isBetween(200, 300);
        assertThat(ref.airports().size()).isGreaterThan(4_000);
        assertThat(ref.airlines().size()).isGreaterThan(1_000);
    }

    @Test
    void regionOfInterest() {
        assertThat(ref.countries().lookup(30.05, 31.24).code()).isEqualTo("EGY"); // Cairo
        assertThat(ref.countries().lookup(34.93, 32.86).code())
                .isEqualTo("CYP"); // Troodos (Nicosia is split: N. Cyprus = CYN)
        assertThat(ref.countries().lookup(31.99, 34.95).code())
                .isEqualTo("ISR"); // near Ben Gurion airport
        assertThat(ref.countries().lookup(33.0, 30.0)).isNull(); // Mediterranean
        assertThat(ref.countries().lookup(27.0, 35.0)).isNull(); // Red Sea

        assertThat(ref.airports().nearest(30.12, 31.40).airport().code()).isEqualTo("HECA");
        assertThat(ref.airports().nearest(34.875, 33.625).airport().code()).isEqualTo("LCLK");

        assertThat(ref.airlines().forCallsign("MSR967").name()).containsIgnoringCase("egypt");
    }
}
