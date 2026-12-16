package skyline.adsb.sinks.hbase;

import java.nio.charset.StandardCharsets;
import java.util.Map;
import org.apache.hadoop.hbase.client.Put;

/** {@link HBaseRow} → HBase {@link Put}. Pure, unit-tested. */
public final class Puts {

    private Puts() {}

    /**
     * One Put with every cell at {@link HBaseRow#timestamp}.
     *
     * @throws IllegalArgumentException for a row without table, key or cells, or a cell name that
     *     is not {@code family:qualifier}
     */
    public static Put toPut(HBaseRow row) {
        if (row.table == null || row.table.isBlank()) {
            throw new IllegalArgumentException("row without table: " + row);
        }
        if (row.rowKey == null || row.rowKey.isEmpty()) {
            throw new IllegalArgumentException("row without key: " + row);
        }
        if (row.cells == null || row.cells.isEmpty()) {
            throw new IllegalArgumentException("row without cells: " + row);
        }
        Put put = new Put(bytes(row.rowKey), row.timestamp);
        for (Map.Entry<String, String> c : row.cells.entrySet()) {
            int colon = c.getKey().indexOf(':');
            if (colon <= 0 || colon == c.getKey().length() - 1) {
                throw new IllegalArgumentException(
                        "cell name must be family:qualifier, got '" + c.getKey() + "' in " + row);
            }
            if (c.getValue() == null) {
                throw new IllegalArgumentException("null value for " + c.getKey() + " in " + row);
            }
            put.addColumn(
                    bytes(c.getKey().substring(0, colon)),
                    bytes(c.getKey().substring(colon + 1)),
                    row.timestamp,
                    bytes(c.getValue()));
        }
        return put;
    }

    private static byte[] bytes(String s) {
        return s.getBytes(StandardCharsets.UTF_8);
    }
}
