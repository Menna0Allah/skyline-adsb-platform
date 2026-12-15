package skyline.adsb.realtime.functions;

import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.util.Collector;
import skyline.adsb.realtime.model.AirspaceStat;

/** Stamps the window end on the aggregated {@link AirspaceStat}. */
public class AirspaceWindowEnd
        extends ProcessWindowFunction<AirspaceStat, AirspaceStat, String, TimeWindow> {

    private static final long serialVersionUID = 1L;

    @Override
    public void process(
            String key, Context ctx, Iterable<AirspaceStat> stats, Collector<AirspaceStat> out) {
        for (AirspaceStat s : stats) {
            s.windowEnd = ctx.window().getEnd();
            out.collect(s);
        }
    }
}
