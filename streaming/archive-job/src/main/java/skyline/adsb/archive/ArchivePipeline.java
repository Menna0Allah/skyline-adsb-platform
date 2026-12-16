package skyline.adsb.archive;

import org.apache.flink.connector.file.sink.FileSink;
import org.apache.flink.core.fs.Path;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.functions.sink.filesystem.OutputFileConfig;
import org.apache.flink.streaming.api.functions.sink.filesystem.rollingpolicies.OnCheckpointRollingPolicy;
import skyline.adsb.archive.model.ArchivedPosition;
import skyline.adsb.archive.model.InvalidRecord;
import skyline.adsb.archive.model.RawRecord;
import skyline.adsb.archive.parquet.InvalidRowFormat;
import skyline.adsb.archive.parquet.ParquetRows;
import skyline.adsb.archive.parquet.PositionRowFormat;
import skyline.adsb.archive.parquet.RowFormat;

/**
 * The archive job's graph without its Kafka source, so tests can feed it from memory: raw records →
 * validate → Parquet files in {@code dt=/hour=} folders, valid and invalid rows apart.
 *
 * <p>Exactly-once: the {@code FileSink} writes "in-progress" files (hidden: their names start with
 * a dot) and only makes them visible when a checkpoint completes. The Kafka offsets are part of the
 * same checkpoint. After a failure the job goes back to the last checkpoint: rows after it are read
 * again from Kafka, and the hidden files that held them are discarded, so no row is written twice.
 */
public final class ArchivePipeline {

    private ArchivePipeline() {}

    /** The validated streams. */
    public record Outputs(
            DataStream<ArchivedPosition> positions, DataStream<InvalidRecord> invalid) {}

    public static Outputs build(DataStream<RawRecord> raw) {
        SingleOutputStreamOperator<ArchivedPosition> valid =
                raw.process(new ArchiveParseFunction()).name("validate").uid("validate");
        return new Outputs(valid, valid.getSideOutput(ArchiveParseFunction.INVALID));
    }

    /** Writes both streams under the given base paths. */
    public static void sinkTo(Outputs out, String positionsPath, String invalidPath) {
        out.positions()
                .sinkTo(positionsSink(positionsPath))
                .name("parquet-positions")
                .uid("parquet-positions");
        out.invalid()
                .sinkTo(invalidSink(invalidPath))
                .name("parquet-invalid")
                .uid("parquet-invalid");
    }

    /** Valid rows, in the UTC hour of {@code event_ts}. */
    public static FileSink<ArchivedPosition> positionsSink(String basePath) {
        return sink(
                basePath, new PositionRowFormat(), new HourBucketAssigner<>(p -> p.event.eventTs));
    }

    /** Invalid rows, in the UTC hour of the Kafka timestamp. */
    public static FileSink<InvalidRecord> invalidSink(String basePath) {
        return sink(basePath, new InvalidRowFormat(), new HourBucketAssigner<>(r -> r.kafkaTs));
    }

    private static <T> FileSink<T> sink(
            String basePath, RowFormat<T> format, HourBucketAssigner<T> buckets) {
        return FileSink.forBulkFormat(new Path(basePath), ParquetRows.factory(format))
                .withBucketAssigner(buckets)
                // Bulk formats can only be finished on a checkpoint: the checkpoint interval is the
                // file roll interval (5 min by default).
                .withRollingPolicy(OnCheckpointRollingPolicy.build())
                .withOutputFileConfig(
                        OutputFileConfig.builder()
                                .withPartPrefix("part")
                                .withPartSuffix(".parquet")
                                .build())
                .build();
    }
}
