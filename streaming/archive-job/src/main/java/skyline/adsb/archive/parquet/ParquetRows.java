package skyline.adsb.archive.parquet;

import java.util.Map;
import org.apache.flink.formats.parquet.ParquetWriterFactory;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.api.WriteSupport;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.io.OutputFile;
import org.apache.parquet.io.api.RecordConsumer;

/**
 * Parquet writers for the archive's row types, written directly against Parquet's {@link
 * WriteSupport}: no Avro layer, and the column names and types are exactly the Hive table's. Files
 * are Snappy-compressed (the codec Hive and Spark read by default).
 */
public final class ParquetRows {

    /** Footer key holding the row format's class, for anyone inspecting a file by hand. */
    public static final String FORMAT_KEY = "skyline.adsb.row_format";

    private ParquetRows() {}

    /** A {@link ParquetWriterFactory} for Flink's {@code FileSink} bulk format. */
    public static <T> ParquetWriterFactory<T> factory(RowFormat<T> format) {
        return new ParquetWriterFactory<>(out -> writer(out, format));
    }

    /** One Parquet writer (also used by tests to write without Flink). */
    public static <T> ParquetWriter<T> writer(OutputFile out, RowFormat<T> format)
            throws java.io.IOException {
        return new Builder<>(out, format)
                .withCompressionCodec(CompressionCodecName.SNAPPY)
                .withWriteMode(org.apache.parquet.hadoop.ParquetFileWriter.Mode.CREATE)
                .build();
    }

    private static final class Builder<T> extends ParquetWriter.Builder<T, Builder<T>> {

        private final RowFormat<T> format;

        Builder(OutputFile out, RowFormat<T> format) {
            super(out);
            this.format = format;
        }

        @Override
        protected Builder<T> self() {
            return this;
        }

        @Override
        protected WriteSupport<T> getWriteSupport(Configuration conf) {
            return new RowWriteSupport<>(format);
        }
    }

    private static final class RowWriteSupport<T> extends WriteSupport<T> {

        private final RowFormat<T> format;
        private RecordConsumer consumer;
        private RowWriter writer;

        RowWriteSupport(RowFormat<T> format) {
            this.format = format;
        }

        @Override
        public WriteContext init(Configuration conf) {
            return new WriteContext(
                    format.schema(), Map.of(FORMAT_KEY, format.getClass().getName()));
        }

        @Override
        public void prepareForWrite(RecordConsumer recordConsumer) {
            consumer = recordConsumer;
            writer = new RowWriter(format.schema(), recordConsumer);
        }

        @Override
        public void write(T row) {
            consumer.startMessage();
            format.write(row, writer);
            consumer.endMessage();
        }
    }
}
