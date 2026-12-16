package skyline.adsb.realtime;

import java.time.Duration;
import org.apache.flink.api.common.eventtime.SerializableTimestampAssigner;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.windowing.assigners.SlidingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.assigners.TumblingProcessingTimeWindows;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.functions.AircraftEventsFunction;
import skyline.adsb.realtime.functions.AircraftStateFunction;
import skyline.adsb.realtime.functions.AirspaceAggregate;
import skyline.adsb.realtime.functions.AirspaceWindowEnd;
import skyline.adsb.realtime.functions.DedupeFunction;
import skyline.adsb.realtime.functions.EnrichFunction;
import skyline.adsb.realtime.functions.IngestCount;
import skyline.adsb.realtime.functions.LatestEvent;
import skyline.adsb.realtime.functions.ParseFunction;
import skyline.adsb.realtime.model.AirspaceStat;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.DlqMessage;
import skyline.adsb.realtime.model.IngestStat;
import skyline.adsb.realtime.model.Movement;
import skyline.adsb.realtime.output.InfluxPoints;
import skyline.adsb.realtime.rules.HBaseStateRules;
import skyline.adsb.sinks.hbase.HBaseRow;

/**
 * The operator graph of the realtime job (ARCHITECTURE §3.3), without sources and sinks, so the
 * MiniCluster test (task 3.9) can feed fixture lines and collect every output.
 *
 * <pre>
 * raw ─ parse ─┬─ DLQ, ingest ticks
 *              └─ watermarks ─ keyBy(hex) dedupe ─ enrich ─┬─ keyBy(hex) sliding window: latest per aircraft
 *                                                          │     └─ keyBy(country|band) tumbling = slide → airspace
 *                                                          ├─ keyBy(hex) rules → alerts, positions, movements
 *                                                          └─ keyBy(hex) + alerts: aircraft-state → HBase rows
 * </pre>
 *
 * <p><b>Input order:</b> the reports of one aircraft must arrive in order. In the job this holds
 * because the Kafka key is {@code hex} (one partition per aircraft) and the source is chained to
 * the parser; the per-aircraft rules skip a report older than the latest one seen.
 */
public final class Pipeline {

    private Pipeline() {}

    /** All outputs of the job. */
    public record Outputs(
            DataStream<DlqMessage> dlq,
            DataStream<EnrichedEvent> enriched,
            DataStream<AirspaceStat> airspace,
            DataStream<EnrichedEvent> positions,
            DataStream<Movement> movements,
            DataStream<Alert> alerts,
            DataStream<IngestStat> ingestion,
            DataStream<HBaseRow> hbaseRows) {

        /** Every InfluxDB point, as line protocol, in one stream for one sink. */
        public DataStream<String> influxLines() {
            return airspace.map(InfluxPoints::airspace)
                    .name("points-airspace")
                    .returns(String.class)
                    .union(
                            positions
                                    .map(InfluxPoints::position)
                                    .name("points-position")
                                    .returns(String.class),
                            movements
                                    .map(InfluxPoints::movement)
                                    .name("points-movement")
                                    .returns(String.class),
                            alerts.map(InfluxPoints::alert)
                                    .name("points-alert")
                                    .returns(String.class),
                            ingestion
                                    .map(InfluxPoints::ingestion)
                                    .name("points-ingestion")
                                    .returns(String.class));
        }
    }

    public static Outputs build(DataStream<String> raw, JobConfig cfg) {
        // 2. parse + validate
        SingleOutputStreamOperator<PositionEvent> parsed =
                raw.process(new ParseFunction()).name("parse-validate").uid("parse-validate");

        // 3. watermarks (event time = event_ts)
        DataStream<PositionEvent> timed =
                parsed.assignTimestampsAndWatermarks(
                                WatermarkStrategy.<PositionEvent>forBoundedOutOfOrderness(
                                                cfg.seconds("watermark-ooo-s"))
                                        .withTimestampAssigner(
                                                (SerializableTimestampAssigner<PositionEvent>)
                                                        (e, previous) -> e.eventTs)
                                        .withIdleness(cfg.seconds("idleness-s")))
                        .name("watermarks")
                        .uid("watermarks");

        // 4. dedupe, 5. enrich
        DataStream<EnrichedEvent> enriched =
                timed.keyBy(e -> e.hex)
                        .process(
                                new DedupeFunction(
                                        Duration.ofMinutes(cfg.getLong("dedupe-ttl-min")),
                                        cfg.getLong("near-duplicate-ms")))
                        .name("dedupe")
                        .uid("dedupe")
                        .map(
                                new EnrichFunction(
                                        cfg.get("reference-data-dir"),
                                        cfg.getDouble("airport-radius-km")))
                        .name("enrich")
                        .uid("enrich");

        // 6. windows: latest position per aircraft per sliding window, then count per key
        DataStream<AirspaceStat> airspace =
                enriched.keyBy(en -> en.event.hex)
                        .window(SlidingEventTimeWindows.of(cfg.windowSize(), cfg.windowSlide()))
                        .reduce(new LatestEvent())
                        .name("latest-per-aircraft")
                        .uid("latest-per-aircraft")
                        .keyBy(en -> AirspaceAggregate.countryKey(en) + "|" + en.altBand)
                        .window(TumblingEventTimeWindows.of(cfg.windowSlide()))
                        .aggregate(new AirspaceAggregate(), new AirspaceWindowEnd())
                        .name("airspace")
                        .uid("airspace");

        // 7. per-aircraft rules
        SingleOutputStreamOperator<Alert> alerts =
                enriched.keyBy(en -> en.event.hex)
                        .process(
                                new AircraftEventsFunction(
                                        cfg.seconds("position-interval-s").toMillis()))
                        .name("aircraft-rules")
                        .uid("aircraft-rules");

        DataStream<IngestStat> ingestion =
                parsed.getSideOutput(ParseFunction.INGEST)
                        .keyBy(t -> t.source)
                        .window(TumblingProcessingTimeWindows.of(cfg.seconds("ingest-window-s")))
                        .aggregate(new IngestCount(), new IngestCount.WindowEnd())
                        .name("ingestion-counts")
                        .uid("ingestion-counts");

        // 8. per-aircraft HBase state: latest state, counters, flight sessions (Phase 4, ADR-0011)
        DataStream<HBaseRow> hbaseRows =
                enriched.keyBy(en -> en.event.hex)
                        .connect(alerts.keyBy(a -> a.hex))
                        .process(
                                new AircraftStateFunction(
                                        new HBaseStateRules(
                                                cfg.get("hbase-table-aircraft"),
                                                cfg.get("hbase-table-flights"),
                                                cfg.seconds("hbase-state-interval-s").toMillis(),
                                                cfg.seconds("flight-update-interval-s").toMillis(),
                                                Duration.ofMinutes(cfg.getLong("flight-gap-min"))
                                                        .toMillis()),
                                        Duration.ofHours(cfg.getLong("hbase-state-ttl-h"))))
                        .name("aircraft-state")
                        .uid("aircraft-state");

        return new Outputs(
                parsed.getSideOutput(ParseFunction.DLQ),
                enriched,
                airspace,
                alerts.getSideOutput(AircraftEventsFunction.POSITIONS),
                alerts.getSideOutput(AircraftEventsFunction.MOVEMENTS),
                alerts,
                ingestion,
                hbaseRows);
    }
}
