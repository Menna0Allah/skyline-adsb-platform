package skyline.adsb.realtime.functions;

import java.util.EnumMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.common.parse.DlqRecord;
import skyline.adsb.common.parse.ErrorReason;
import skyline.adsb.common.parse.EventParser;
import skyline.adsb.common.parse.ParseResult;
import skyline.adsb.realtime.model.DlqMessage;
import skyline.adsb.realtime.model.IngestTick;

/**
 * Step 2 of ARCHITECTURE §3.3: raw Kafka value → valid {@link PositionEvent}, or a DLQ record on
 * the {@link #DLQ} side output. Every record also produces an {@link IngestTick} on {@link #INGEST}
 * for the {@code ingestion} counts. Metrics: {@code eventsValid}, {@code dlq_<reason>}.
 */
public class ParseFunction extends ProcessFunction<String, PositionEvent> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<DlqMessage> DLQ = new OutputTag<>("dlq") {};
    public static final OutputTag<IngestTick> INGEST = new OutputTag<>("ingest") {};

    public static final String UNKNOWN_SOURCE = "unknown";

    private transient EventParser parser;
    private transient Counter valid;
    private transient Map<ErrorReason, Counter> invalid;

    @Override
    public void open(OpenContext ctx) {
        parser = new EventParser();
        valid = getRuntimeContext().getMetricGroup().counter("eventsValid");
        invalid = new EnumMap<>(ErrorReason.class);
        for (ErrorReason r : ErrorReason.values()) {
            invalid.put(r, getRuntimeContext().getMetricGroup().counter("dlq_" + r.wire()));
        }
    }

    @Override
    public void processElement(String raw, Context ctx, Collector<PositionEvent> out) {
        long now = System.currentTimeMillis();
        ParseResult r = parser.parse(raw, now);
        if (r.isValid()) {
            valid.inc();
            out.collect(r.event());
            ctx.output(INGEST, new IngestTick(r.event().source, false));
        } else {
            invalid.get(r.reason()).inc();
            ctx.output(
                    DLQ,
                    new DlqMessage(
                            r.hex(), DlqRecord.toJson(r, DlqRecord.STAGE_FLINK_REALTIME, now)));
            ctx.output(INGEST, new IngestTick(UNKNOWN_SOURCE, true));
        }
    }
}
