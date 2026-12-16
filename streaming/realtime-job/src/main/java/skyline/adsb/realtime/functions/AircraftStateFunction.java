package skyline.adsb.realtime.functions;

import java.time.Duration;
import java.util.List;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.co.KeyedCoProcessFunction;
import org.apache.flink.util.Collector;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.HBaseAircraftState;
import skyline.adsb.realtime.rules.HBaseStateRules;
import skyline.adsb.sinks.hbase.HBaseRow;

/**
 * Per-aircraft HBase state, keyed by {@code hex}: input 1 = enriched reports, input 2 = alerts;
 * output = rows for the HBase sink. The logic is {@link HBaseStateRules}; this class adds the keyed
 * state and the event-time timer that closes a flight after the session gap.
 *
 * <p>The state outlives a flight (the daily counters need it) but expires {@code stateTtl} after
 * its last update, so aircraft that are gone do not keep state forever.
 */
public class AircraftStateFunction
        extends KeyedCoProcessFunction<String, EnrichedEvent, Alert, HBaseRow> {

    private static final long serialVersionUID = 1L;

    private final HBaseStateRules rules;
    private final Duration stateTtl;

    private transient ValueState<HBaseAircraftState> state;
    private transient Counter lateDropped;
    private transient Counter flightsStarted;
    private transient Counter flightsClosed;

    public AircraftStateFunction(HBaseStateRules rules, Duration stateTtl) {
        this.rules = rules;
        this.stateTtl = stateTtl;
    }

    @Override
    public void open(OpenContext ctx) {
        ValueStateDescriptor<HBaseAircraftState> desc =
                new ValueStateDescriptor<>("hbase-aircraft", HBaseAircraftState.class);
        desc.enableTimeToLive(
                StateTtlConfig.newBuilder(stateTtl)
                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                        .build());
        state = getRuntimeContext().getState(desc);
        lateDropped = getRuntimeContext().getMetricGroup().counter("hbaseStateLateDropped");
        flightsStarted = getRuntimeContext().getMetricGroup().counter("flightsStarted");
        flightsClosed = getRuntimeContext().getMetricGroup().counter("flightsClosed");
    }

    @Override
    public void processElement1(EnrichedEvent en, Context ctx, Collector<HBaseRow> out)
            throws Exception {
        HBaseAircraftState s = current();
        long previousStart = s.flight == null ? Long.MIN_VALUE : s.flight.startTs;
        List<HBaseRow> rows = rules.onPosition(s, en);
        if (rows == null) {
            lateDropped.inc();
            return;
        }
        if (previousStart != Long.MIN_VALUE && s.flight.startTs != previousStart) {
            flightsClosed.inc(); // closed by a gap seen in the data, before the timer fired
        }
        if (s.flight.startTs != previousStart) {
            flightsStarted.inc();
        }
        rows.forEach(out::collect);

        if (s.gapTimer != 0) {
            ctx.timerService().deleteEventTimeTimer(s.gapTimer);
        }
        s.gapTimer = s.lastTs + rules.gapMs();
        ctx.timerService().registerEventTimeTimer(s.gapTimer);
        state.update(s);
    }

    @Override
    public void processElement2(Alert alert, Context ctx, Collector<HBaseRow> out)
            throws Exception {
        HBaseAircraftState s = current();
        out.collect(rules.onAlert(s, alert));
        state.update(s);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<HBaseRow> out)
            throws Exception {
        HBaseAircraftState s = state.value();
        if (s == null || timestamp != s.gapTimer) {
            return;
        }
        HBaseRow closed = rules.onGap(s, ctx.getCurrentKey());
        if (closed != null) {
            flightsClosed.inc();
            out.collect(closed);
        }
        s.gapTimer = 0;
        state.update(s);
    }

    private HBaseAircraftState current() throws Exception {
        HBaseAircraftState s = state.value();
        return s != null ? s : new HBaseAircraftState();
    }
}
