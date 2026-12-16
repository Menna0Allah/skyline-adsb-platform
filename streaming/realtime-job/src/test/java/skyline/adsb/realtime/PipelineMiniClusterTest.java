package skyline.adsb.realtime;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import java.util.function.Predicate;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import java.util.stream.Collectors;
import java.util.stream.LongStream;
import java.util.stream.Stream;
import org.apache.flink.api.common.functions.Partitioner;
import org.apache.flink.api.java.functions.KeySelector;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.PipelineOptions;
import org.apache.flink.runtime.testutils.MiniClusterResourceConfiguration;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.test.junit5.MiniClusterExtension;
import org.apache.flink.util.CloseableIterator;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.RegisterExtension;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.parse.EventIds;
import skyline.adsb.realtime.model.AirspaceStat;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.DlqMessage;
import skyline.adsb.realtime.model.IngestStat;
import skyline.adsb.realtime.model.Movement;
import skyline.adsb.realtime.rules.RowKeys;
import skyline.adsb.sinks.hbase.HBaseRow;

/**
 * Task 3.9: the whole operator graph ({@link Pipeline}) on a Flink MiniCluster, parallelism 2, with
 * Kryo disabled (every record and state type must be a Flink POJO).
 *
 * <p>Input, all within the last hour (the parser rejects events older than 2 h):
 *
 * <ul>
 *   <li><b>A</b> {@code 0a0001}: cruising over Egypt at 36,000 ft, a report every 5 s for 2 min;
 *       squawk 7700 from +60 s. Plus a 1 ms near-duplicate, an exact duplicate and a late 7500
 *       report (older than its latest report: must not raise an alert).
 *   <li><b>B</b> {@code 0a0002}: over the sea, descending at −6,000 fpm for 1 min, then silent →
 *       rapid descent + signal lost. Its first 3 lines are sent twice.
 *   <li><b>C</b> {@code 0a0003}: on the ground at HECA, then takes off → one departure.
 *   <li>10 invalid records: the 8 invalid fixtures, a non-JSON line, an event 3 h old.
 * </ul>
 *
 * The bounded input ends with a final watermark, so every window and timer fires.
 *
 * <p>Task 4.3: the job runs a <b>second time</b> on the same input and must produce exactly the
 * same HBase rows (same keys, cell timestamps and values): the row key determinism test. A
 * restarted job replays reports in the same order, so it overwrites rows instead of adding
 * duplicate flights.
 */
class PipelineMiniClusterTest {

    @RegisterExtension
    static final MiniClusterExtension MINI_CLUSTER =
            new MiniClusterExtension(
                    new MiniClusterResourceConfiguration.Builder()
                            .setNumberTaskManagers(1)
                            .setNumberSlotsPerTaskManager(2)
                            .build());

    private static final ObjectMapper MAPPER = new ObjectMapper();
    private static final Path FIXTURES =
            Path.of(System.getProperty("fixtures.dir", "../../tests/fixtures"));
    private static final Path REFERENCE =
            Path.of("..", "common", "src", "test", "resources", "reference");

    private static final String A = "0a0001";
    private static final String B = "0a0002";
    private static final String C = "0a0003";

    /** Start of the scenario: 30 min ago, on a whole minute so window ends are predictable. */
    private static final long T = (System.currentTimeMillis() - 30 * 60_000L) / 60_000L * 60_000L;

    private static ObjectNode template;

    // Outputs of the single job run
    private static final List<DlqMessage> dlq = new ArrayList<>();
    private static final List<EnrichedEvent> enriched = new ArrayList<>();
    private static final List<AirspaceStat> airspace = new ArrayList<>();
    private static final List<EnrichedEvent> positions = new ArrayList<>();
    private static final List<Movement> movements = new ArrayList<>();
    private static final List<Alert> alerts = new ArrayList<>();
    private static final List<IngestStat> ingestion = new ArrayList<>();
    private static final List<String> influxLines = new ArrayList<>();
    private static final List<HBaseRow> hbaseRows = new ArrayList<>();
    private static final List<HBaseRow> hbaseRowsSecondRun = new ArrayList<>();

    private static boolean ran;

    /**
     * Runs the job once, before the first test. Not {@code @BeforeAll}: the extension connects
     * {@code getExecutionEnvironment()} to the shared MiniCluster per test only.
     */
    @BeforeEach
    void runJobOnce() throws Exception {
        if (!ran) {
            runJob();
            runJobForHBaseRowsOnly();
            ran = true;
        }
    }

    private static void runJob() throws Exception {
        template =
                (ObjectNode)
                        MAPPER.readTree(
                                FIXTURES.resolve("events/valid/replay_airborne.json").toFile());

        StreamExecutionEnvironment env = environment();
        Pipeline.Outputs out = Pipeline.build(rawInput(env), config());

        CloseableIterator<DlqMessage> dlqIt = out.dlq().collectAsync();
        CloseableIterator<EnrichedEvent> enrichedIt = out.enriched().collectAsync();
        CloseableIterator<AirspaceStat> airspaceIt = out.airspace().collectAsync();
        CloseableIterator<EnrichedEvent> positionsIt = out.positions().collectAsync();
        CloseableIterator<Movement> movementsIt = out.movements().collectAsync();
        CloseableIterator<Alert> alertsIt = out.alerts().collectAsync();
        CloseableIterator<IngestStat> ingestionIt = out.ingestion().collectAsync();
        CloseableIterator<String> linesIt = out.influxLines().collectAsync();
        CloseableIterator<HBaseRow> hbaseIt = out.hbaseRows().collectAsync();

        env.executeAsync("realtime-pipeline-test");

        drain(dlqIt, dlq);
        drain(enrichedIt, enriched);
        drain(airspaceIt, airspace);
        drain(positionsIt, positions);
        drain(movementsIt, movements);
        drain(alertsIt, alerts);
        drain(ingestionIt, ingestion);
        drain(linesIt, influxLines);
        drain(hbaseIt, hbaseRows);
    }

    /** The same job and input again, collecting only the HBase rows (determinism test). */
    private static void runJobForHBaseRowsOnly() throws Exception {
        StreamExecutionEnvironment env = environment();
        CloseableIterator<HBaseRow> it =
                Pipeline.build(rawInput(env), config()).hbaseRows().collectAsync();
        env.executeAsync("realtime-pipeline-test-run-2");
        drain(it, hbaseRowsSecondRun);
    }

    private static StreamExecutionEnvironment environment() {
        Configuration conf = new Configuration();
        conf.set(PipelineOptions.GENERIC_TYPES, false);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.configure(conf); // not getExecutionEnvironment(conf): that starts a private cluster
        env.setParallelism(2);
        return env;
    }

    private static JobConfig config() {
        return JobConfig.of(Map.of("reference-data-dir", REFERENCE.toAbsolutePath().toString()));
    }

    /**
     * Like Kafka (key = hex → one partition per aircraft): every line of one aircraft goes to the
     * same parse subtask, in order. Plain round-robin would reorder an aircraft's reports.
     */
    private static DataStream<String> rawInput(StreamExecutionEnvironment env) throws IOException {
        return env.fromData(input().toArray(new String[0]))
                .setParallelism(1)
                .partitionCustom(new HexPartitioner(), new HexOfLine());
    }

    /**
     * The {@code hex} of a raw line, or "" when it has none (like a Kafka record with a null key).
     */
    static final class HexOfLine implements KeySelector<String, String> {
        private static final Pattern HEX = Pattern.compile("\"hex\"\\s*:\\s*\"([^\"]*)\"");

        @Override
        public String getKey(String line) {
            Matcher m = HEX.matcher(line);
            return m.find() ? m.group(1) : "";
        }
    }

    static final class HexPartitioner implements Partitioner<String> {
        @Override
        public int partition(String hex, int numPartitions) {
            return Math.floorMod(hex.hashCode(), numPartitions);
        }
    }

    private static <T> void drain(CloseableIterator<T> it, List<T> into) throws Exception {
        try (it) {
            it.forEachRemaining(into::add);
        }
    }

    // --- input ---------------------------------------------------------------------------------

    private static List<String> input() throws IOException {
        List<String> lines = new ArrayList<>();
        List<String> aLines = new ArrayList<>();
        List<String> bLines = new ArrayList<>();

        for (int s = 0; s <= 120; s += 5) {
            String a =
                    event(
                            A,
                            T + s * 1000L,
                            30.0 + s * 0.0005,
                            31.0,
                            36_000,
                            false,
                            450.0,
                            10.0,
                            0,
                            s >= 60 ? "7700" : "3402");
            aLines.add(a);
            lines.add(a);
            if (s == 10) {
                // live-API style copy: same position, event_ts 1 ms earlier → other event_id
                lines.add(
                        event(
                                A,
                                T + s * 1000L - 1,
                                30.0 + s * 0.0005,
                                31.0,
                                36_000,
                                false,
                                450.0,
                                10.0,
                                0,
                                "3402"));
            }
            if (s <= 60) {
                String b =
                        event(
                                B,
                                T + s * 1000L,
                                33.0 - s * 0.002,
                                28.0,
                                20_000 - s * 100,
                                false,
                                450.0,
                                180.0,
                                -6_000,
                                "5512");
                bLines.add(b);
                lines.add(b);
            }
            if (s <= 30) {
                boolean ground = s < 10;
                lines.add(
                        event(
                                C,
                                T + s * 1000L,
                                30.1219 + s * 0.0002,
                                31.4056,
                                ground ? 0 : s * 50,
                                ground,
                                ground ? 120.0 : 160.0,
                                50.0,
                                ground ? 0 : 2_000,
                                "2001"));
            }
        }

        // exact duplicates (Flume re-delivery)
        lines.addAll(bLines.subList(0, 3));
        lines.add(aLines.get(12)); // A at +60 s, the first 7700 report

        // late report for A: older than its latest, other position → kept by dedupe, ignored by
        // rules
        lines.add(event(A, T + 22_500, 30.5, 31.0, 36_000, false, 450.0, 10.0, 0, "7500"));

        // invalid records
        try (Stream<Path> files = Files.list(FIXTURES.resolve("events/invalid"))) {
            for (Path f : files.sorted().toList()) {
                lines.add(Files.readString(f, StandardCharsets.UTF_8));
            }
        }
        lines.add("this is not json");
        lines.add(event(A, T - 150 * 60_000L, 30.0, 31.0, 36_000, false, 450.0, 10.0, 0, "3402"));
        return lines;
    }

    private static String event(
            String hex,
            long ts,
            double lat,
            double lon,
            int alt,
            boolean onGround,
            double gs,
            double track,
            int rate,
            String squawk) {
        ObjectNode n = template.deepCopy();
        n.put("hex", hex);
        n.put("flight", "MSR" + hex.substring(3));
        n.put("lat", lat);
        n.put("lon", lon);
        n.put("alt_baro_ft", alt);
        n.put("on_ground", onGround);
        n.put("gs_kt", gs);
        n.put("track_deg", track);
        n.put("baro_rate_fpm", rate);
        n.put("squawk", squawk);
        n.put("event_ts", ts);
        n.put("ingest_ts", ts);
        n.put("source_event_ts", ts - 180_000_000L);
        n.put("event_id", EventIds.compute(hex, ts, lat, lon));
        return n.toString();
    }

    // --- assertions ------------------------------------------------------------------------------

    private static long count(List<EnrichedEvent> events, String hex) {
        return events.stream().filter(e -> e.event.hex.equals(hex)).count();
    }

    @Test
    void invalidRecordsGoToTheDlqWithTheirReason() throws Exception {
        assertThat(dlq).hasSize(10);
        Map<String, Long> reasons =
                dlq.stream()
                        .map(m -> json(m.json).get("error_reason").asText())
                        .collect(Collectors.groupingBy(r -> r, Collectors.counting()));
        assertThat(reasons)
                .containsEntry("schema_violation", 8L)
                .containsEntry("parse_error", 1L)
                .containsEntry("out_of_time_window", 1L);
        assertThat(dlq)
                .allSatisfy(
                        m ->
                                assertThat(json(m.json).get("stage").asText())
                                        .isEqualTo("flink-realtime"));
        assertThat(dlq.stream().filter(m -> m.key == null)).isNotEmpty(); // the non-JSON line
        assertThat(dlq.stream().filter(m -> A.equals(m.key))).hasSize(1); // the old event
    }

    @Test
    void duplicatesAreDroppedButTheLateReportIsKept() {
        assertThat(count(enriched, A)).isEqualTo(25 + 1); // 25 reports + the late one
        assertThat(count(enriched, B)).isEqualTo(13);
        assertThat(count(enriched, C)).isEqualTo(7);
        assertThat(enriched.stream().map(e -> e.event.eventId).distinct()).hasSize(enriched.size());
    }

    @Test
    void enrichmentUsesTheReferenceData() {
        EnrichedEvent a =
                enriched.stream().filter(e -> e.event.hex.equals(A)).findFirst().orElseThrow();
        assertThat(a.countryCode).isEqualTo("EGY");
        assertThat(a.altBand).isEqualTo("gt_35k");
        assertThat(a.airlineName).isEqualTo("Egyptair");
        EnrichedEvent b =
                enriched.stream().filter(e -> e.event.hex.equals(B)).findFirst().orElseThrow();
        assertThat(b.countryCode).isNull();
        assertThat(b.overWater).isTrue();
        assertThat(b.phase).isEqualTo("descent");
    }

    @Test
    void airspaceCountsEachAircraftOncePerWindow() {
        Predicate<AirspaceStat> aKey = s -> s.country.equals("EGY") && s.altBand.equals("gt_35k");
        List<AirspaceStat> aStats = airspace.stream().filter(aKey).toList();
        // A reports from T to T+120 s → 1 min windows sliding 15 s end at T+15 … T+180
        assertThat(windowEnds(aStats)).isEqualTo(endsFrom(15, 180));
        assertThat(aStats)
                .allSatisfy(
                        s -> {
                            assertThat(s.aircraftCount).isEqualTo(1);
                            assertThat(s.avgGsKt).isEqualTo(450.0);
                        });

        List<AirspaceStat> bStats =
                airspace.stream()
                        .filter(
                                s ->
                                        s.country.equals(AirspaceStat.WATER)
                                                && s.altBand.equals("10k_25k"))
                        .toList();
        assertThat(windowEnds(bStats)).isEqualTo(endsFrom(15, 120));
        assertThat(bStats)
                .allSatisfy(
                        s -> {
                            assertThat(s.aircraftCount).isEqualTo(1);
                            assertThat(s.descending).isEqualTo(1);
                        });

        // window [T, T+60): A, B and C (C last seen climbing, lt_10k) → 3 aircraft in total
        List<AirspaceStat> at60 = airspace.stream().filter(s -> s.windowEnd == T + 60_000).toList();
        assertThat(at60.stream().mapToLong(s -> s.aircraftCount).sum()).isEqualTo(3);
        assertThat(at60)
                .anySatisfy(
                        s -> {
                            assertThat(s.country).isEqualTo("EGY");
                            assertThat(s.altBand).isEqualTo("lt_10k");
                            assertThat(s.climbing).isEqualTo(1);
                        });

        // no key is ever emitted twice for the same window
        assertThat(
                        airspace.stream()
                                .map(s -> s.country + "|" + s.altBand + "|" + s.windowEnd)
                                .distinct())
                .hasSize(airspace.size());
    }

    @Test
    void mapPositionsSkipDuplicatesAndLateReports() {
        assertThat(count(positions, A)).isEqualTo(25);
        assertThat(count(positions, B)).isEqualTo(13);
        assertThat(count(positions, C)).isEqualTo(7);
    }

    @Test
    void takeOffAtHecaIsOneDeparture() {
        assertThat(movements).hasSize(1);
        Movement m = movements.get(0);
        assertThat(m.airportCode).isEqualTo("HECA");
        assertThat(m.direction).isEqualTo(Movement.DEPARTURE);
        assertThat(m.hex).isEqualTo(C);
        assertThat(m.eventTs).isEqualTo(T + 10_000);
    }

    @Test
    void exactlyTheExpectedAlerts() {
        assertThat(alerts)
                .extracting(a -> a.type + " " + a.hex + " +" + (a.eventTs - T) / 1000 + "s")
                .containsExactlyInAnyOrder(
                        "squawk_7700 " + A + " +60s",
                        "rapid_descent " + B + " +5s",
                        "signal_lost " + B + " +360s"); // last report +60 s, then 5 min silence
        assertThat(alerts).noneMatch(a -> a.type.equals("squawk_7500")); // the late report
    }

    @Test
    void influxLinesCoverEveryMeasurement() {
        Map<String, Long> byMeasurement =
                influxLines.stream()
                        .collect(
                                Collectors.groupingBy(
                                        l -> l.substring(0, l.indexOf(',')),
                                        Collectors.counting()));
        assertThat(byMeasurement)
                .containsEntry("aircraft_position", 45L)
                .containsEntry("airport_movements", 1L)
                .containsEntry("alerts", 3L)
                .containsEntry("airspace", (long) airspace.size());
        assertThat(influxLines)
                .anyMatch(
                        l ->
                                l.startsWith(
                                        "alerts,hex="
                                                + A
                                                + ",severity=critical,type=squawk_7700 "));
        // ingestion counts use processing-time windows, which may not fire before a short
        // bounded job ends; whatever is emitted must be well formed
        assertThat(ingestion).allSatisfy(s -> assertThat(s.source).isIn("replay", "unknown"));
    }

    @Test
    void hbaseStateRowsHoldTheLatestStateAndCounters() {
        List<HBaseRow> aState =
                rows("adsb:aircraft", A).filter(r -> r.get("s", "lat") != null).toList();
        HBaseRow latest =
                aState.stream()
                        .max(java.util.Comparator.comparingLong(r -> r.timestamp))
                        .orElseThrow();
        assertThat(latest.timestamp).isEqualTo(T + 120_000); // throttled to 10 s: 0, 10 … 120 s
        assertThat(latest.get("s", "squawk")).isEqualTo("7700");
        assertThat(latest.get("s", "country")).isEqualTo("EGY");
        assertThat(latest.get("c", "positions_today")).isEqualTo("25"); // no duplicate, no late one
        assertThat(aState).hasSize(13);

        assertThat(rows("adsb:aircraft", A).filter(r -> r.get("c", "alerts_today") != null))
                .extracting(r -> r.get("c", "last_alert_type") + "=" + r.get("c", "alerts_today"))
                .containsExactly("squawk_7700=1");
        assertThat(rows("adsb:aircraft", B).filter(r -> r.get("c", "alerts_today") != null))
                .extracting(r -> r.get("c", "last_alert_type") + "=" + r.get("c", "alerts_today"))
                .containsExactlyInAnyOrder("rapid_descent=1", "signal_lost=2");
    }

    @Test
    void oneFlightPerAircraftClosedAtTheEnd() {
        for (String hex : List.of(A, B, C)) {
            List<HBaseRow> flights = rows("adsb:flights", hex).toList();
            assertThat(flights.stream().map(r -> r.rowKey).distinct())
                    .as("flight keys of %s", hex)
                    .containsExactly(RowKeys.flight(hex, T));
            assertThat(flights)
                    .filteredOn(r -> "closed".equals(r.get("f", "status")))
                    .singleElement()
                    .satisfies(r -> assertThat(r.get("f", "start_ts")).isEqualTo(Long.toString(T)));
        }
        HBaseRow cClosed =
                rows("adsb:flights", C)
                        .filter(r -> "closed".equals(r.get("f", "status")))
                        .findFirst()
                        .orElseThrow();
        assertThat(cClosed.get("f", "origin")).isEqualTo("HECA"); // took off on the ground there
        assertThat(cClosed.get("f", "max_alt_ft")).isEqualTo("1500");
        assertThat(cClosed.get("f", "positions")).isEqualTo("7");
        assertThat(cClosed.get("f", "end_ts")).isEqualTo(Long.toString(T + 30_000));
    }

    @Test
    void secondRunWritesExactlyTheSameRows() {
        assertThat(hbaseRows).isNotEmpty();
        assertThat(hbaseRowsSecondRun).containsExactlyInAnyOrderElementsOf(hbaseRows);
    }

    private static Stream<HBaseRow> rows(String table, String hex) {
        return hbaseRows.stream()
                .filter(r -> r.table.equals(table))
                .filter(
                        r ->
                                r.rowKey.equals(hex)
                                        || r.rowKey.startsWith(RowKeys.flightPrefix(hex)));
    }

    private static Set<Long> windowEnds(List<AirspaceStat> stats) {
        return stats.stream().map(s -> s.windowEnd).collect(Collectors.toCollection(TreeSet::new));
    }

    private static Set<Long> endsFrom(int firstS, int lastS) {
        return LongStream.rangeClosed(firstS / 15, lastS / 15)
                .mapToObj(i -> T + i * 15_000L)
                .collect(Collectors.toCollection(TreeSet::new));
    }

    private static com.fasterxml.jackson.databind.JsonNode json(String s) {
        try {
            return MAPPER.readTree(s);
        } catch (IOException e) {
            throw new IllegalStateException(e);
        }
    }
}
