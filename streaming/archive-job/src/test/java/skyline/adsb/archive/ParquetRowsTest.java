package skyline.adsb.archive;

import static org.assertj.core.api.Assertions.assertThat;

import java.nio.file.Path;
import java.util.List;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.LocalOutputFile;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import skyline.adsb.archive.model.ArchivedPosition;
import skyline.adsb.archive.model.InvalidRecord;
import skyline.adsb.archive.model.RawRecord;
import skyline.adsb.archive.parquet.InvalidRowFormat;
import skyline.adsb.archive.parquet.ParquetRows;
import skyline.adsb.archive.parquet.PositionRowFormat;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.common.parse.EventParser;
import skyline.adsb.common.parse.ParseResult;

/** Write → read back: every column, NULLs, Snappy, schema names (they are the Hive columns). */
class ParquetRowsTest {

    @TempDir Path dir;

    @Test
    void positionRowRoundTripsEveryColumn() throws Exception {
        PositionEvent e = new PositionEvent();
        e.schemaVersion = 1;
        e.eventId = "0082e5a9a50f750f0e97ee207aca0be8a375f7eb";
        e.hex = "4d2420";
        e.flight = "WMT446";
        e.registration = "9H-WAK";
        e.aircraftType = "A21N";
        e.category = "A3";
        e.dbFlags = 1;
        e.lat = 33.62403;
        e.lon = 28.850498;
        e.altBaroFt = 39025;
        e.onGround = false;
        e.gsKt = 474.0;
        e.trackDeg = 136.88;
        e.baroRateFpm = -64;
        e.squawk = "7700";
        e.emergency = "general";
        e.sourceType = "adsb_icao";
        e.eventTs = 1797270558322L;
        e.ingestTs = 1797270559000L;
        e.source = "replay";
        e.sourceEventTs = 1797000000000L;
        ArchivedPosition row = new ArchivedPosition(e, new RawRecord(3, 42L, 1797270559100L, "{}"));

        Path file = dir.resolve("p.parquet");
        try (ParquetWriter<ArchivedPosition> w =
                ParquetRows.writer(new LocalOutputFile(file), new PositionRowFormat())) {
            w.write(row);
        }

        List<Group> rows = ParquetFiles.rows(file);
        assertThat(rows).hasSize(1);
        Group g = rows.get(0);
        assertThat(g.getInteger("schema_version", 0)).isEqualTo(1);
        assertThat(g.getString("event_id", 0)).isEqualTo(e.eventId);
        assertThat(g.getString("hex", 0)).isEqualTo("4d2420");
        assertThat(g.getString("flight", 0)).isEqualTo("WMT446");
        assertThat(g.getString("registration", 0)).isEqualTo("9H-WAK");
        assertThat(g.getString("aircraft_type", 0)).isEqualTo("A21N");
        assertThat(g.getString("category", 0)).isEqualTo("A3");
        assertThat(g.getInteger("db_flags", 0)).isEqualTo(1);
        assertThat(g.getDouble("lat", 0)).isEqualTo(33.62403);
        assertThat(g.getDouble("lon", 0)).isEqualTo(28.850498);
        assertThat(g.getInteger("alt_baro_ft", 0)).isEqualTo(39025);
        assertThat(g.getBoolean("on_ground", 0)).isFalse();
        assertThat(g.getDouble("gs_kt", 0)).isEqualTo(474.0);
        assertThat(g.getDouble("track_deg", 0)).isEqualTo(136.88);
        assertThat(g.getInteger("baro_rate_fpm", 0)).isEqualTo(-64);
        assertThat(g.getString("squawk", 0)).isEqualTo("7700");
        assertThat(g.getString("emergency", 0)).isEqualTo("general");
        assertThat(g.getString("source_type", 0)).isEqualTo("adsb_icao");
        assertThat(g.getLong("event_ts", 0)).isEqualTo(1797270558322L);
        assertThat(g.getLong("ingest_ts", 0)).isEqualTo(1797270559000L);
        assertThat(g.getString("source", 0)).isEqualTo("replay");
        assertThat(g.getLong("source_event_ts", 0)).isEqualTo(1797000000000L);
        assertThat(g.getInteger("kafka_partition", 0)).isEqualTo(3);
        assertThat(g.getLong("kafka_offset", 0)).isEqualTo(42L);
        assertThat(g.getLong("kafka_ts", 0)).isEqualTo(1797270559100L);

        ParquetMetadata footer = ParquetFiles.footer(file);
        assertThat(footer.getFileMetaData().getSchema()).isEqualTo(PositionRowFormat.SCHEMA);
        assertThat(footer.getBlocks().get(0).getColumns().get(0).getCodec())
                .isEqualTo(CompressionCodecName.SNAPPY);
        assertThat(footer.getFileMetaData().getKeyValueMetaData())
                .containsEntry(ParquetRows.FORMAT_KEY, PositionRowFormat.class.getName());
    }

    @Test
    void missingOptionalValuesAreNull() throws Exception {
        // A real fixture with null db_flags, emergency, source_event_ts
        String line = TestRecords.validLines().get(0);
        RawRecord rec = TestRecords.record(0, 7, line);
        ParseResult r = new EventParser().parse(line, rec.kafkaTs);
        assertThat(r.isValid()).isTrue();

        Path file = dir.resolve("n.parquet");
        try (ParquetWriter<ArchivedPosition> w =
                ParquetRows.writer(new LocalOutputFile(file), new PositionRowFormat())) {
            w.write(new ArchivedPosition(r.event(), rec));
        }
        Group g = ParquetFiles.rows(file).get(0);
        assertThat(ParquetFiles.isNull(g, "db_flags")).isTrue();
        assertThat(ParquetFiles.isNull(g, "emergency")).isTrue();
        assertThat(ParquetFiles.isNull(g, "source_event_ts")).isTrue();
        assertThat(g.getString("hex", 0)).isEqualTo(r.event().hex);
    }

    @Test
    void invalidRowRoundTrips() throws Exception {
        String line = TestRecords.invalidLines().get(0);
        RawRecord rec = new RawRecord(1, 5, 1797270559100L, line);
        InvalidRecord inv = new InvalidRecord(new EventParser().parse(line, rec.kafkaTs), rec);
        RawRecord nul = new RawRecord(1, 6, 1797270559200L, null);
        InvalidRecord invNull = new InvalidRecord(new EventParser().parse("", 0), nul);

        Path file = dir.resolve("i.parquet");
        try (ParquetWriter<InvalidRecord> w =
                ParquetRows.writer(new LocalOutputFile(file), new InvalidRowFormat())) {
            w.write(inv);
            w.write(invNull);
        }
        List<Group> rows = ParquetFiles.rows(file);
        assertThat(rows).hasSize(2);
        assertThat(rows.get(0).getString("error_reason", 0)).isEqualTo("schema_violation");
        assertThat(rows.get(0).getString("raw", 0)).isEqualTo(line);
        assertThat(rows.get(0).getLong("kafka_offset", 0)).isEqualTo(5L);
        assertThat(rows.get(1).getString("error_reason", 0)).isEqualTo("parse_error");
        assertThat(ParquetFiles.isNull(rows.get(1), "raw")).isTrue();
        assertThat(ParquetFiles.isNull(rows.get(1), "hex")).isTrue();
    }
}
