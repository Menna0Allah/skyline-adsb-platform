package skyline.adsb.archive.parquet;

import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import skyline.adsb.archive.model.ArchivedPosition;
import skyline.adsb.common.model.PositionEvent;

/**
 * Parquet layout of {@code /data/raw/live} = Hive {@code raw_live_positions} (DATA_CONTRACTS §10):
 * the position event v1 columns with their JSON names, then the Kafka coordinates. Timestamps stay
 * epoch milliseconds ({@code int64}), as in the event contract. Partition columns {@code dt} and
 * {@code hour} live in the folder names, not in the file.
 */
public final class PositionRowFormat implements RowFormat<ArchivedPosition> {

    private static final long serialVersionUID = 1L;

    public static final MessageType SCHEMA =
            MessageTypeParser.parseMessageType(
                    """
                    message raw_live_position_v1 {
                      required int32 schema_version;
                      required binary event_id (STRING);
                      required binary hex (STRING);
                      optional binary flight (STRING);
                      optional binary registration (STRING);
                      optional binary aircraft_type (STRING);
                      optional binary category (STRING);
                      optional int32 db_flags;
                      required double lat;
                      required double lon;
                      optional int32 alt_baro_ft;
                      required boolean on_ground;
                      optional double gs_kt;
                      optional double track_deg;
                      optional int32 baro_rate_fpm;
                      optional binary squawk (STRING);
                      optional binary emergency (STRING);
                      optional binary source_type (STRING);
                      required int64 event_ts;
                      required int64 ingest_ts;
                      required binary source (STRING);
                      optional int64 source_event_ts;
                      required int32 kafka_partition;
                      required int64 kafka_offset;
                      required int64 kafka_ts;
                    }
                    """);

    @Override
    public MessageType schema() {
        return SCHEMA;
    }

    @Override
    public void write(ArchivedPosition row, RowWriter out) {
        PositionEvent e = row.event;
        out.int32("schema_version", e.schemaVersion)
                .string("event_id", e.eventId)
                .string("hex", e.hex)
                .string("flight", e.flight)
                .string("registration", e.registration)
                .string("aircraft_type", e.aircraftType)
                .string("category", e.category)
                .int32("db_flags", e.dbFlags)
                .float64("lat", e.lat)
                .float64("lon", e.lon)
                .int32("alt_baro_ft", e.altBaroFt)
                .bool("on_ground", e.onGround)
                .float64("gs_kt", e.gsKt)
                .float64("track_deg", e.trackDeg)
                .int32("baro_rate_fpm", e.baroRateFpm)
                .string("squawk", e.squawk)
                .string("emergency", e.emergency)
                .string("source_type", e.sourceType)
                .int64("event_ts", e.eventTs)
                .int64("ingest_ts", e.ingestTs)
                .string("source", e.source)
                .int64("source_event_ts", e.sourceEventTs)
                .int32("kafka_partition", row.kafkaPartition)
                .int64("kafka_offset", row.kafkaOffset)
                .int64("kafka_ts", row.kafkaTs);
    }
}
