package skyline.adsb.archive;

import java.util.EnumMap;
import java.util.Map;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import skyline.adsb.archive.model.ArchivedPosition;
import skyline.adsb.archive.model.InvalidRecord;
import skyline.adsb.archive.model.RawRecord;
import skyline.adsb.common.parse.ErrorReason;
import skyline.adsb.common.parse.EventParser;
import skyline.adsb.common.parse.ParseResult;

/**
 * Validates each Kafka record on its own (the archiver shares nothing with job 1): valid → {@link
 * ArchivedPosition}, invalid → {@link InvalidRecord} on {@link #INVALID}.
 *
 * <p>The time-window rule ({@code out_of_time_window}) is measured against the <b>Kafka record
 * timestamp</b>, not the clock of the machine. So the result for a record never depends on when the
 * archiver reads it: catching up after an HDFS outage, or re-reading after a restore, gives exactly
 * the same rows. Records without a timestamp fall back to the current time.
 *
 * <p>Metrics: {@code archivedValid}, {@code archivedInvalid_<reason>}.
 */
public class ArchiveParseFunction extends ProcessFunction<RawRecord, ArchivedPosition> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<InvalidRecord> INVALID = new OutputTag<>("invalid") {};

    private transient EventParser parser;
    private transient Counter valid;
    private transient Map<ErrorReason, Counter> invalid;

    @Override
    public void open(OpenContext ctx) {
        parser = new EventParser();
        valid = getRuntimeContext().getMetricGroup().counter("archivedValid");
        invalid = new EnumMap<>(ErrorReason.class);
        for (ErrorReason r : ErrorReason.values()) {
            invalid.put(
                    r, getRuntimeContext().getMetricGroup().counter("archivedInvalid_" + r.wire()));
        }
    }

    @Override
    public void processElement(RawRecord rec, Context ctx, Collector<ArchivedPosition> out) {
        ParseResult r = parse(parser, rec, System.currentTimeMillis());
        if (r.isValid()) {
            valid.inc();
            out.collect(new ArchivedPosition(r.event(), rec));
        } else {
            invalid.get(r.reason()).inc();
            ctx.output(INVALID, new InvalidRecord(r, rec));
        }
    }

    /** Pure function behind {@link #processElement}, for unit tests. */
    static ParseResult parse(EventParser parser, RawRecord rec, long fallbackNowMs) {
        long now = rec.kafkaTs >= 0 ? rec.kafkaTs : fallbackNowMs;
        return parser.parse(rec.value == null ? "" : rec.value, now);
    }
}
