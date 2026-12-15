package skyline.adsb.common.parse;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.DeserializationFeature;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.networknt.schema.JsonSchema;
import com.networknt.schema.JsonSchemaFactory;
import com.networknt.schema.SpecVersion;
import com.networknt.schema.ValidationMessage;
import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Set;
import java.util.stream.Collectors;
import skyline.adsb.common.EventSchema;
import skyline.adsb.common.model.PositionEvent;

/**
 * Turns one raw record (a JSON line from Kafka) into a {@link PositionEvent}, or an error for the
 * DLQ. Checks, in order (ARCHITECTURE §3.3 step 2):
 *
 * <ol>
 *   <li>the record is JSON ({@code parse_error});
 *   <li>it matches the canonical event schema v1 ({@code schema_violation});
 *   <li>{@code event_ts} lies in {@code [now − maxAge, now + maxFuture]} ({@code
 *       out_of_time_window}), a runtime rule that cannot live in a static schema.
 * </ol>
 *
 * <p>Not serializable and not thread-safe in spirit: create one per Flink operator instance in
 * {@code open()}.
 */
public final class EventParser {

    /** ARCHITECTURE §3.3: events older than 2 h are rejected. */
    public static final Duration DEFAULT_MAX_AGE = Duration.ofHours(2);

    /** ARCHITECTURE §3.3: events more than 5 min in the future are rejected. */
    public static final Duration DEFAULT_MAX_FUTURE = Duration.ofMinutes(5);

    private static final int MAX_DETAIL_CHARS = 500;
    private static final int MAX_DETAIL_MESSAGES = 3;

    private final ObjectMapper mapper;
    private final JsonSchema schema;
    private final long maxAgeMs;
    private final long maxFutureMs;

    public EventParser() {
        this(DEFAULT_MAX_AGE, DEFAULT_MAX_FUTURE);
    }

    public EventParser(Duration maxAge, Duration maxFuture) {
        this.mapper = new ObjectMapper().enable(DeserializationFeature.FAIL_ON_TRAILING_TOKENS);
        this.schema = loadSchema();
        this.maxAgeMs = maxAge.toMillis();
        this.maxFutureMs = maxFuture.toMillis();
    }

    private static JsonSchema loadSchema() {
        try (InputStream in = EventSchema.open()) {
            return JsonSchemaFactory.getInstance(SpecVersion.VersionFlag.V202012).getSchema(in);
        } catch (IOException e) {
            throw new UncheckedIOException("Cannot read the event schema", e);
        }
    }

    /** Parses a Kafka record value (UTF-8 bytes). */
    public ParseResult parse(byte[] value, long nowMs) {
        return parse(new String(value, StandardCharsets.UTF_8), nowMs);
    }

    /** Parses one JSON line. {@code nowMs} is the processing time used for the time-window rule. */
    public ParseResult parse(String raw, long nowMs) {
        JsonNode node;
        try {
            node = mapper.readTree(raw);
        } catch (JsonProcessingException e) {
            return ParseResult.error(
                    ErrorReason.PARSE_ERROR, firstLine(e.getOriginalMessage()), null, raw);
        }
        if (node == null || node.isMissingNode()) {
            return ParseResult.error(ErrorReason.PARSE_ERROR, "empty record", null, raw);
        }

        Set<ValidationMessage> violations = schema.validate(node);
        if (!violations.isEmpty()) {
            return ParseResult.error(
                    ErrorReason.SCHEMA_VIOLATION, describe(violations), readableHex(node), raw);
        }

        PositionEvent event = toEvent(node);
        if (event.eventTs < nowMs - maxAgeMs || event.eventTs > nowMs + maxFutureMs) {
            String detail =
                    "event_ts "
                            + event.eventTs
                            + " is "
                            + (event.eventTs - nowMs)
                            + " ms from now, allowed ["
                            + (-maxAgeMs)
                            + ", +"
                            + maxFutureMs
                            + "]";
            return ParseResult.error(ErrorReason.OUT_OF_TIME_WINDOW, detail, event.hex, raw);
        }
        return ParseResult.ok(event);
    }

    /** Maps a schema-valid JSON object to the POJO. */
    static PositionEvent toEvent(JsonNode n) {
        PositionEvent e = new PositionEvent();
        e.schemaVersion = n.get("schema_version").intValue();
        e.eventId = n.get("event_id").textValue();
        e.hex = n.get("hex").textValue();
        e.flight = text(n, "flight");
        e.registration = text(n, "registration");
        e.aircraftType = text(n, "aircraft_type");
        e.category = text(n, "category");
        e.dbFlags = integer(n, "db_flags");
        e.lat = n.get("lat").doubleValue();
        e.lon = n.get("lon").doubleValue();
        e.altBaroFt = integer(n, "alt_baro_ft");
        e.onGround = n.get("on_ground").booleanValue();
        e.gsKt = number(n, "gs_kt");
        e.trackDeg = number(n, "track_deg");
        e.baroRateFpm = integer(n, "baro_rate_fpm");
        e.squawk = text(n, "squawk");
        e.emergency = text(n, "emergency");
        e.sourceType = n.get("source_type").textValue();
        e.eventTs = n.get("event_ts").longValue();
        e.ingestTs = n.get("ingest_ts").longValue();
        e.source = n.get("source").textValue();
        e.sourceEventTs =
                n.hasNonNull("source_event_ts") ? n.get("source_event_ts").longValue() : null;
        return e;
    }

    private static String text(JsonNode n, String field) {
        return n.hasNonNull(field) ? n.get(field).textValue() : null;
    }

    private static Integer integer(JsonNode n, String field) {
        return n.hasNonNull(field) ? n.get(field).intValue() : null;
    }

    private static Double number(JsonNode n, String field) {
        return n.hasNonNull(field) ? n.get(field).doubleValue() : null;
    }

    /** The hex of an invalid event, if it is a short string (used only as the DLQ Kafka key). */
    private static String readableHex(JsonNode node) {
        JsonNode hex = node.path("hex");
        if (hex.isTextual() && !hex.textValue().isEmpty() && hex.textValue().length() <= 7) {
            return hex.textValue();
        }
        return null;
    }

    private static String describe(Set<ValidationMessage> violations) {
        String joined =
                violations.stream()
                        .map(ValidationMessage::getMessage)
                        .sorted()
                        .limit(MAX_DETAIL_MESSAGES)
                        .collect(Collectors.joining("; "));
        if (violations.size() > MAX_DETAIL_MESSAGES) {
            joined += " (+" + (violations.size() - MAX_DETAIL_MESSAGES) + " more)";
        }
        return truncate(joined);
    }

    private static String firstLine(String message) {
        if (message == null) {
            return "not valid JSON";
        }
        int nl = message.indexOf('\n');
        return truncate(nl < 0 ? message : message.substring(0, nl));
    }

    private static String truncate(String s) {
        return s.length() <= MAX_DETAIL_CHARS ? s : s.substring(0, MAX_DETAIL_CHARS) + "…";
    }
}
