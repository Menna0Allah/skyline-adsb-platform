package skyline.adsb.common.parse;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;
import java.util.List;
import java.util.stream.Stream;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;
import skyline.adsb.common.Fixtures;
import skyline.adsb.common.model.PositionEvent;

class EventParserTest {

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static EventParser parser;

    @BeforeAll
    static void setUp() {
        parser = new EventParser();
    }

    static Stream<Path> validFiles() {
        return Fixtures.events("valid").stream();
    }

    static Stream<Path> invalidFiles() {
        return Fixtures.events("invalid").stream();
    }

    /** "now" one second after the event, so the time-window rule passes. */
    private static long nowFor(String json) throws Exception {
        return MAPPER.readTree(json).path("event_ts").asLong() + 1_000;
    }

    @ParameterizedTest
    @MethodSource("validFiles")
    void validFixturesParse(Path file) throws Exception {
        String json = Fixtures.read(file);
        ParseResult r = parser.parse(json, nowFor(json));
        assertThat(r.isValid()).as(r.toString()).isTrue();
        assertThat(r.event().eventId).isEqualTo(MAPPER.readTree(json).path("event_id").asText());
    }

    @ParameterizedTest
    @MethodSource("invalidFiles")
    void invalidFixturesAreSchemaViolationsNamingTheField(Path file) throws Exception {
        JsonNode root = MAPPER.readTree(file.toFile());
        String json = MAPPER.writeValueAsString(root.get("event"));
        // "alt_baro_ft: maximum" -> the detail names "alt_baro_ft";
        // "(root): required event_ts" -> it names "event_ts";
        // "(root): additionalProperties" -> it says "additional".
        String[] expected = root.get("_expected_error").asText().split(":", 2);
        String field = expected[0].trim();
        if (field.equals("(root)")) {
            String[] words = expected[1].trim().split("\\s+");
            field = words[words.length - 1];
            if (field.equals("additionalProperties")) {
                field = "additional";
            }
        }

        ParseResult r = parser.parse(json, System.currentTimeMillis());

        assertThat(r.isValid()).isFalse();
        assertThat(r.reason()).isEqualTo(ErrorReason.SCHEMA_VIOLATION);
        assertThat(r.detail()).as(file.getFileName().toString()).contains(field);
        assertThat(r.raw()).isEqualTo(json);
    }

    @Test
    void mapsEveryField() throws Exception {
        String json = Fixtures.read(Fixtures.dir().resolve("events/valid/replay_airborne.json"));
        PositionEvent e = parser.parse(json, nowFor(json)).event();

        assertThat(e.schemaVersion).isEqualTo(1);
        assertThat(e.eventId).isEqualTo("a537041520f2c8d87ff732f027189fa0a3a5b710");
        assertThat(e.hex).isEqualTo("010246");
        assertThat(e.flight).isEqualTo("MSR967");
        assertThat(e.registration).isEqualTo("SU-GFV");
        assertThat(e.aircraftType).isEqualTo("A21N");
        assertThat(e.category).isEqualTo("A3");
        assertThat(e.dbFlags).isZero();
        assertThat(e.isMilitary()).isFalse();
        assertThat(e.lat).isEqualTo(26.714676);
        assertThat(e.lon).isEqualTo(50.440772);
        assertThat(e.altBaroFt).isEqualTo(27975);
        assertThat(e.onGround).isFalse();
        assertThat(e.gsKt).isEqualTo(400.1);
        assertThat(e.trackDeg).isEqualTo(285.8);
        assertThat(e.baroRateFpm).isZero();
        assertThat(e.squawk).isEqualTo("3402");
        assertThat(e.emergency).isEqualTo("none");
        assertThat(e.sourceType).isEqualTo("adsb_icao");
        assertThat(e.eventTs).isEqualTo(1797300023080L);
        assertThat(e.ingestTs).isEqualTo(1797300000000L);
        assertThat(e.source).isEqualTo("replay");
        assertThat(e.sourceEventTs).isEqualTo(1797120023080L);
    }

    @Test
    void nullableFieldsBecomeNull() throws Exception {
        String json =
                "{\"schema_version\":1,\"event_id\":\""
                        + "0".repeat(40)
                        + "\",\"hex\":\"~abc123\","
                        + "\"lat\":30.0,\"lon\":31.0,\"on_ground\":false,\"source_type\":\"tisb_other\","
                        + "\"event_ts\":1797300000000,\"ingest_ts\":1797300000000,\"source\":\"live\","
                        + "\"flight\":null,\"db_flags\":null}";
        PositionEvent e = parser.parse(json, 1797300000000L).event();

        assertThat(e.hex).isEqualTo("~abc123");
        assertThat(e.flight).isNull();
        assertThat(e.dbFlags).isNull();
        assertThat(e.altBaroFt).isNull();
        assertThat(e.gsKt).isNull();
        assertThat(e.trackDeg).isNull();
        assertThat(e.baroRateFpm).isNull();
        assertThat(e.squawk).isNull();
        assertThat(e.sourceEventTs).isNull();
    }

    @Test
    void militaryFlagIsBitOne() {
        PositionEvent e = new PositionEvent();
        e.dbFlags = 1 | 8;
        assertThat(e.isMilitary()).isTrue();
        e.dbFlags = 2;
        assertThat(e.isMilitary()).isFalse();
    }

    @Test
    void notJsonIsAParseError() {
        for (String raw : List.of("not json", "{\"hex\":", "{} trailing", "")) {
            ParseResult r = parser.parse(raw, 0L);
            assertThat(r.reason()).as("input: '%s'", raw).isEqualTo(ErrorReason.PARSE_ERROR);
            assertThat(r.hex()).isNull();
            assertThat(r.raw()).isEqualTo(raw);
        }
    }

    @Test
    void jsonThatIsNotAnObjectIsASchemaViolation() {
        assertThat(parser.parse("[1,2]", 0L).reason()).isEqualTo(ErrorReason.SCHEMA_VIOLATION);
    }

    @Test
    void schemaViolationKeepsAReadableHexForTheDlqKey() throws Exception {
        String json =
                MAPPER.writeValueAsString(
                        MAPPER.readTree(
                                        Fixtures.dir()
                                                .resolve("events/invalid/speed_too_high.json")
                                                .toFile())
                                .get("event"));
        ParseResult r = parser.parse(json, 0L);
        assertThat(r.hex()).matches("^~?[0-9a-f]{6}$");
    }

    @Test
    void timeWindowRejectsOldAndFutureEvents() throws Exception {
        String json = Fixtures.read(Fixtures.dir().resolve("events/valid/api_airborne.json"));
        long ts = MAPPER.readTree(json).path("event_ts").asLong();
        long twoHours = 2 * 3600 * 1000L;
        long fiveMin = 5 * 60 * 1000L;

        assertThat(parser.parse(json, ts + twoHours).isValid()).isTrue();
        assertThat(parser.parse(json, ts + twoHours + 1).reason())
                .isEqualTo(ErrorReason.OUT_OF_TIME_WINDOW);
        assertThat(parser.parse(json, ts - fiveMin).isValid()).isTrue();
        ParseResult future = parser.parse(json, ts - fiveMin - 1);
        assertThat(future.reason()).isEqualTo(ErrorReason.OUT_OF_TIME_WINDOW);
        assertThat(future.hex()).isNotNull();
        assertThat(future.detail()).contains("event_ts");
    }

    @Test
    void parsesKafkaBytes() throws Exception {
        String json = Fixtures.read(Fixtures.dir().resolve("events/valid/api_on_ground.json"));
        ParseResult r = parser.parse(json.getBytes(StandardCharsets.UTF_8), nowFor(json));
        assertThat(r.isValid()).isTrue();
        assertThat(r.event().onGround).isTrue();
    }
}
