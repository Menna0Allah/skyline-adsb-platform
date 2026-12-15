package skyline.adsb.realtime.functions;

import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import skyline.adsb.realtime.model.IngestStat;
import skyline.adsb.realtime.model.IngestTick;

/** Counts valid and DLQ records per source in one processing-time window. */
public class IngestCount implements AggregateFunction<IngestTick, IngestStat, IngestStat> {

    private static final long serialVersionUID = 1L;

    @Override
    public IngestStat createAccumulator() {
        return new IngestStat();
    }

    @Override
    public IngestStat add(IngestTick t, IngestStat acc) {
        acc.source = t.source;
        if (t.dlq) {
            acc.dlqCount++;
        } else {
            acc.eventsIn++;
        }
        return acc;
    }

    @Override
    public IngestStat getResult(IngestStat acc) {
        return acc;
    }

    @Override
    public IngestStat merge(IngestStat a, IngestStat b) {
        a.source = a.source != null ? a.source : b.source;
        a.eventsIn += b.eventsIn;
        a.dlqCount += b.dlqCount;
        return a;
    }

    /** Stamps the window end. */
    public static class WindowEnd
            extends ProcessWindowFunction<IngestStat, IngestStat, String, TimeWindow> {

        private static final long serialVersionUID = 1L;

        @Override
        public void process(
                String key, Context ctx, Iterable<IngestStat> stats, Collector<IngestStat> out) {
            for (IngestStat s : stats) {
                s.windowEnd = ctx.window().getEnd();
                out.collect(s);
            }
        }
    }
}
