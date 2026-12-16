package skyline.adsb.sinks.hbase;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

/**
 * One row write for the {@link HBaseSink}: a table, a row key, one cell timestamp and the cells.
 *
 * <p>A Flink POJO (public fields, no-arg constructor), so it travels between operators without
 * Kryo. Cells are keyed {@code "family:qualifier"}; every value is stored as UTF-8 text (readable
 * in the HBase shell and REST). A row is written as one HBase {@code Put}: it replaces the given
 * cells and leaves the row's other cells alone.
 *
 * <p>The timestamp becomes the version of every cell. With {@code VERSIONS => 1} HBase keeps the
 * cell with the highest timestamp, so writing the same row again is harmless, and an older write (a
 * replay after a restart) can never hide a newer one (ADR-0011).
 */
public class HBaseRow {

    /** Table name, with namespace: {@code adsb:aircraft}. */
    public String table;

    public String rowKey;

    /** Cell version, epoch millis (event time). */
    public long timestamp;

    /** {@code "family:qualifier"} → value. Null values are not allowed (skip the cell instead). */
    public Map<String, String> cells = new HashMap<>();

    public HBaseRow() {}

    public HBaseRow(String table, String rowKey, long timestamp) {
        this.table = table;
        this.rowKey = rowKey;
        this.timestamp = timestamp;
    }

    /** Adds a cell; a null value is skipped, so the cell keeps its previous value in HBase. */
    public HBaseRow cell(String family, String qualifier, Object value) {
        if (value != null) {
            cells.put(family + ":" + qualifier, value.toString());
        }
        return this;
    }

    /** The value of {@code family:qualifier}, or null. */
    public String get(String family, String qualifier) {
        return cells.get(family + ":" + qualifier);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof HBaseRow r)) {
            return false;
        }
        return timestamp == r.timestamp
                && Objects.equals(table, r.table)
                && Objects.equals(rowKey, r.rowKey)
                && Objects.equals(cells, r.cells);
    }

    @Override
    public int hashCode() {
        return Objects.hash(table, rowKey, timestamp, cells);
    }

    @Override
    public String toString() {
        return "HBaseRow{" + table + ", " + rowKey + ", ts=" + timestamp + ", " + cells + '}';
    }
}
