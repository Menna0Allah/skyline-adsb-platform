package skyline.adsb.archive;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.Map;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.Test;
import skyline.adsb.archive.model.InvalidRecord;
import skyline.adsb.archive.model.RawRecord;
import skyline.adsb.common.parse.EventParser;
import skyline.adsb.common.parse.ParseResult;

/** Pure parts of the archive job: config, folders, validation, Kafka record mapping. */
class ArchiveRulesTest {

    private final EventParser parser = new EventParser();

    // --- config ---

    @Test
    void configDefaults() {
        ArchiveConfig c = ArchiveConfig.from(new String[0], Map.of());
        assertThat(c.get("group-id")).isEqualTo("hdfs-archiver");
        assertThat(c.get("output-path")).isEqualTo("hdfs://namenode:8020/data/raw/live");
        assertThat(c.get("invalid-path")).isEqualTo("hdfs://namenode:8020/data/raw/live_invalid");
        assertThat(c.checkpointInterval()).isEqualTo(Duration.ofMinutes(5));
        assertThat(c.startAtEarliest()).isTrue();
    }

    @Test
    void configEnvThenArgs() {
        ArchiveConfig c =
                ArchiveConfig.from(
                        new String[] {"--checkpoint-interval-s", "60", "--starting-offsets=latest"},
                        Map.of(
                                "ARCHIVE_CHECKPOINT_INTERVAL_S", "120",
                                "ARCHIVE_OUTPUT_PATH", "hdfs://nn:8020/x"));
        assertThat(c.checkpointInterval()).isEqualTo(Duration.ofSeconds(60));
        assertThat(c.get("output-path")).isEqualTo("hdfs://nn:8020/x");
        assertThat(c.startAtEarliest()).isFalse();
    }

    @Test
    void configRejectsBadValues() {
        assertThatThrownBy(
                        () ->
                                ArchiveConfig.of(Map.of("starting-offsets", "middle"))
                                        .startAtEarliest())
                .hasMessageContaining("earliest or latest");
        assertThatThrownBy(
                        () ->
                                ArchiveConfig.of(Map.of("checkpoint-interval-s", "1"))
                                        .checkpointInterval())
                .hasMessageContaining(">= 10");
        assertThatThrownBy(() -> ArchiveConfig.from(new String[] {"oops"}, Map.of()))
                .hasMessageContaining("Unexpected argument");
    }

    // --- folders ---

    @Test
    void bucketIsTheUtcHourOfTheTimestamp() {
        // 2026-12-16T09:59:59.999Z and the next millisecond
        long t = 1797415199999L;
        assertThat(HourBucketAssigner.bucketOf(t)).isEqualTo("dt=2026-12-16/hour=09");
        assertThat(HourBucketAssigner.bucketOf(t + 1)).isEqualTo("dt=2026-12-16/hour=10");
        // midnight rolls the date: 2026-12-16T23:59:59.999Z → 2026-12-17T00:00Z
        long midnight = 1797465600000L;
        assertThat(HourBucketAssigner.bucketOf(midnight - 1)).isEqualTo("dt=2026-12-16/hour=23");
        assertThat(HourBucketAssigner.bucketOf(midnight)).isEqualTo("dt=2026-12-17/hour=00");
    }

    @Test
    void assignerUsesTheRowTimestampNotTheClock() {
        HourBucketAssigner<Long> a = new HourBucketAssigner<>(ts -> ts);
        assertThat(a.getBucketId(1797465600000L, null)).isEqualTo("dt=2026-12-17/hour=00");
    }

    // --- validation ---

    @Test
    void validFixturesAreValidWhenKafkaTimeIsNearTheEvent() {
        for (String line : TestRecords.validLines()) {
            ParseResult r = ArchiveParseFunction.parse(parser, TestRecords.record(0, 1, line), 0);
            assertThat(r.isValid()).as(line).isTrue();
        }
    }

    @Test
    void timeWindowIsMeasuredAgainstTheKafkaTimestampNotTheClock() {
        String line = TestRecords.validLines().get(0);
        long eventTs = TestRecords.eventTs(line);

        // Read years later (catch-up, re-read after restore): the result does not change.
        long muchLater = eventTs + Duration.ofDays(400).toMillis();
        RawRecord inTime = new RawRecord(0, 1, eventTs + 60_000, line);
        assertThat(ArchiveParseFunction.parse(parser, inTime, muchLater).isValid()).isTrue();

        // A record that entered Kafka 3 h after the event is too old, whenever it is read.
        RawRecord late = new RawRecord(0, 2, eventTs + Duration.ofHours(3).toMillis(), line);
        ParseResult r = ArchiveParseFunction.parse(parser, late, eventTs);
        assertThat(r.isValid()).isFalse();
        assertThat(r.reason().wire()).isEqualTo("out_of_time_window");

        // No Kafka timestamp (-1): fall back to the given clock.
        RawRecord noTs = new RawRecord(0, 3, -1, line);
        assertThat(ArchiveParseFunction.parse(parser, noTs, eventTs).isValid()).isTrue();
        assertThat(ArchiveParseFunction.parse(parser, noTs, muchLater).isValid()).isFalse();
    }

    @Test
    void invalidRecordsKeepReasonCoordinatesAndTheOriginalText() {
        for (String line : TestRecords.invalidLines()) {
            RawRecord rec = new RawRecord(4, 99, System.currentTimeMillis(), line);
            ParseResult r = ArchiveParseFunction.parse(parser, rec, 0);
            assertThat(r.isValid()).as(line).isFalse();
            InvalidRecord inv = new InvalidRecord(r, rec);
            assertThat(inv.errorReason).isEqualTo("schema_violation");
            assertThat(inv.errorDetail).isNotBlank();
            assertThat(inv.raw).isEqualTo(line);
            assertThat(inv.kafkaPartition).isEqualTo(4);
            assertThat(inv.kafkaOffset).isEqualTo(99);
        }
    }

    @Test
    void emptyAndNullValuesAreParseErrors() {
        RawRecord nul = new RawRecord(0, 1, 1_000, null);
        ParseResult r = ArchiveParseFunction.parse(parser, nul, 0);
        assertThat(r.reason().wire()).isEqualTo("parse_error");
        assertThat(new InvalidRecord(r, nul).raw).isNull();

        RawRecord garbage = new RawRecord(0, 2, 1_000, "not json {");
        assertThat(ArchiveParseFunction.parse(parser, garbage, 0).reason().wire())
                .isEqualTo("parse_error");
    }

    // --- Kafka mapping ---

    @Test
    void kafkaRecordKeepsPartitionOffsetTimestampAndText() {
        ConsumerRecord<byte[], byte[]> cr =
                new ConsumerRecord<>(
                        "adsb.positions.raw",
                        5,
                        1234L,
                        "4d2420".getBytes(java.nio.charset.StandardCharsets.UTF_8),
                        "{\"a\":\"é\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8));
        RawRecord r = RawRecordDeserializer.toRaw(cr);
        assertThat(r.kafkaPartition).isEqualTo(5);
        assertThat(r.kafkaOffset).isEqualTo(1234L);
        assertThat(r.kafkaTs).isEqualTo(cr.timestamp());
        assertThat(r.value).isEqualTo("{\"a\":\"é\"}");

        ConsumerRecord<byte[], byte[]> tombstone =
                new ConsumerRecord<>("adsb.positions.raw", 0, 1L, null, null);
        assertThat(RawRecordDeserializer.toRaw(tombstone).value).isNull();
    }
}
