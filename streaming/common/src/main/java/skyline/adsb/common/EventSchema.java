package skyline.adsb.common;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;

/**
 * Where the position event JSON Schema lives inside the jar.
 *
 * <p>The file is copied at build time from {@code ingestion/common/schemas/} (the canonical copy,
 * shared with the Python producers), so Flink and the producers always validate against the same
 * contract. See docs/DATA_CONTRACTS.md §3.
 */
public final class EventSchema {

    /** Value of the {@code schema_version} field this code understands. */
    public static final int VERSION = 1;

    /** Classpath location of the schema for {@link #VERSION}. */
    public static final String RESOURCE = "/schemas/position_event.v" + VERSION + ".schema.json";

    private EventSchema() {}

    /** Opens the schema file; the caller closes the stream. */
    public static InputStream open() {
        InputStream in = EventSchema.class.getResourceAsStream(RESOURCE);
        if (in == null) {
            throw new UncheckedIOException(
                    new IOException("Event schema not on the classpath: " + RESOURCE));
        }
        return in;
    }
}
