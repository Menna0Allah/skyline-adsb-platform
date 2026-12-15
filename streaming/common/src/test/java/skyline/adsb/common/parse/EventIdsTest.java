package skyline.adsb.common.parse;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Path;
import java.util.List;
import org.junit.jupiter.api.Test;
import skyline.adsb.common.Fixtures;

class EventIdsTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    @Test
    void canonicalStringMatchesTheContractExample() {
        // DATA_CONTRACTS §3.2
        assertThat(EventIds.canonical("010246", 1797300023080L, 26.714676, 50.440772))
                .isEqualTo("010246|1797300023080|26.714676|50.440772");
    }

    @Test
    void alwaysSixDecimalsWithADot() {
        assertThat(EventIds.canonical("abcdef", 1L, 30.0, -0.5))
                .isEqualTo("abcdef|1|30.000000|-0.500000");
    }

    @Test
    void matchesTheIdsWrittenByThePythonProducers() throws Exception {
        // Only the valid fixtures: invalid ones were made by editing a field of a valid event
        // and keep its old event_id on purpose.
        List<Path> files = Fixtures.events("valid");
        int checked = 0;
        for (Path f : files) {
            JsonNode e = MAPPER.readTree(f.toFile());
            String expected = e.path("event_id").asText();
            String actual =
                    EventIds.compute(
                            e.get("hex").asText(),
                            e.get("event_ts").asLong(),
                            e.get("lat").asDouble(),
                            e.get("lon").asDouble());
            assertThat(actual).as(f.getFileName().toString()).isEqualTo(expected);
            checked++;
        }
        assertThat(checked).isEqualTo(4);
    }
}
