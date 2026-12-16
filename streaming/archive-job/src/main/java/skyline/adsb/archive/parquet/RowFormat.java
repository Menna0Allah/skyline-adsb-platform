package skyline.adsb.archive.parquet;

import java.io.Serializable;
import org.apache.parquet.schema.MessageType;

/**
 * How one row type is laid out in Parquet: its schema and how a row fills it. Implementations keep
 * the schema in a static field ({@link MessageType} is not serializable).
 */
public interface RowFormat<T> extends Serializable {

    /** Parquet schema; its column names and types are the Hive table's (batch/sql/). */
    MessageType schema();

    /** Writes the fields of one row. Null values are simply not written (optional columns). */
    void write(T row, RowWriter out);
}
