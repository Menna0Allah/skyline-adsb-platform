package skyline.adsb.archive.parquet;

import org.apache.parquet.io.api.Binary;
import org.apache.parquet.io.api.RecordConsumer;
import org.apache.parquet.schema.MessageType;

/**
 * Writes the fields of one row by column name into Parquet's {@link RecordConsumer}. A null value
 * writes nothing, which Parquet reads back as NULL (the column must be {@code optional}).
 */
public final class RowWriter {

    private final MessageType schema;
    private final RecordConsumer consumer;

    RowWriter(MessageType schema, RecordConsumer consumer) {
        this.schema = schema;
        this.consumer = consumer;
    }

    public RowWriter string(String name, String value) {
        if (value != null) {
            int i = start(name);
            consumer.addBinary(Binary.fromString(value));
            consumer.endField(name, i);
        }
        return this;
    }

    public RowWriter int32(String name, Integer value) {
        if (value != null) {
            int i = start(name);
            consumer.addInteger(value);
            consumer.endField(name, i);
        }
        return this;
    }

    public RowWriter int64(String name, Long value) {
        if (value != null) {
            int i = start(name);
            consumer.addLong(value);
            consumer.endField(name, i);
        }
        return this;
    }

    public RowWriter float64(String name, Double value) {
        if (value != null) {
            int i = start(name);
            consumer.addDouble(value);
            consumer.endField(name, i);
        }
        return this;
    }

    public RowWriter bool(String name, Boolean value) {
        if (value != null) {
            int i = start(name);
            consumer.addBoolean(value);
            consumer.endField(name, i);
        }
        return this;
    }

    private int start(String name) {
        int i = schema.getFieldIndex(name);
        consumer.startField(name, i);
        return i;
    }
}
