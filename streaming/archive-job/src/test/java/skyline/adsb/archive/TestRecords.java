package skyline.adsb.archive;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.stream.Stream;
import skyline.adsb.archive.model.RawRecord;

/** Kafka-like test records built from the shared event fixtures ({@code tests/fixtures/events}). */
final class TestRecords {

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private TestRecords() {}

    static Path fixtures() {
        return Path.of(System.getProperty("fixtures.dir", "../../tests/fixtures"), "events");
    }

    /** The valid fixture events as compact JSON lines, sorted by file name. */
    static List<String> validLines() {
        return lines("valid", false);
    }

    /** The invalid fixture events (the {@code event} object of each file), sorted by file name. */
    static List<String> invalidLines() {
        return lines("invalid", true);
    }

    /** {@code event_ts} of a JSON line. */
    static long eventTs(String line) {
        try {
            return MAPPER.readTree(line).get("event_ts").asLong();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** A record as Kafka would deliver it, stamped one second after the event. */
    static RawRecord record(int partition, long offset, String line) {
        return new RawRecord(partition, offset, eventTs(line) + 1_000, line);
    }

    private static List<String> lines(String sub, boolean wrapped) {
        List<String> out = new ArrayList<>();
        try (Stream<Path> files = Files.list(fixtures().resolve(sub))) {
            for (Path f : files.filter(p -> p.toString().endsWith(".json")).sorted().toList()) {
                JsonNode node = MAPPER.readTree(f.toFile());
                out.add(MAPPER.writeValueAsString(wrapped ? node.get("event") : node));
            }
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
        return out;
    }
}
