package skyline.adsb.common;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.stream.Stream;

/** Paths to shared test data. Set by surefire (see streaming/pom.xml). */
public final class Fixtures {

    private Fixtures() {}

    /** {@code tests/fixtures/} at the repo root. */
    public static Path dir() {
        return Paths.get(System.getProperty("fixtures.dir", "../../tests/fixtures"));
    }

    /** {@code reference-data/} at the repo root (real downloads; may be absent). */
    public static Path realReferenceData() {
        return Paths.get(System.getProperty("reference.data.dir", "../../reference-data"));
    }

    /** The hand-made reference data in this module's test resources. */
    public static Path testReferenceData() {
        try {
            return Paths.get(Fixtures.class.getResource("/reference").toURI());
        } catch (URISyntaxException e) {
            throw new IllegalStateException(e);
        }
    }

    public static String read(Path file) {
        try {
            return Files.readString(file, StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /** All {@code *.json} files in {@code tests/fixtures/events/<sub>}, sorted. */
    public static List<Path> events(String sub) {
        try (Stream<Path> files = Files.list(dir().resolve("events").resolve(sub))) {
            return files.filter(p -> p.toString().endsWith(".json")).sorted().toList();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }
}
