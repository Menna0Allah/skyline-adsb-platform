package skyline.adsb.realtime.functions;

import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.AircraftState;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.Movement;
import skyline.adsb.realtime.rules.AlertRules;
import skyline.adsb.realtime.rules.MovementDetector;
import skyline.adsb.realtime.rules.PositionThrottle;

/**
 * Per-aircraft rules, keyed by {@code hex}: alerts (main output), map positions ({@link
 * #POSITIONS}, at most one per aircraft per interval) and airport movements ({@link #MOVEMENTS}).
 *
 * <p>Out-of-order events (older than the latest seen) do not update the rules. An event-time timer
 * {@value AlertRules#SIGNAL_LOST_AFTER_MS} ms after the latest event raises "signal lost" when it
 * applies, then clears the state, so state only lives while an aircraft is reporting.
 */
public class AircraftEventsFunction extends KeyedProcessFunction<String, EnrichedEvent, Alert> {

    private static final long serialVersionUID = 1L;

    public static final OutputTag<EnrichedEvent> POSITIONS = new OutputTag<>("positions") {};
    public static final OutputTag<Movement> MOVEMENTS = new OutputTag<>("movements") {};

    private final long positionIntervalMs;

    private transient ValueState<AircraftState> state;
    private transient Counter alerts;

    public AircraftEventsFunction(long positionIntervalMs) {
        this.positionIntervalMs = positionIntervalMs;
    }

    @Override
    public void open(OpenContext ctx) {
        state =
                getRuntimeContext()
                        .getState(new ValueStateDescriptor<>("aircraft", AircraftState.class));
        alerts = getRuntimeContext().getMetricGroup().counter("alertsRaised");
    }

    @Override
    public void processElement(EnrichedEvent en, Context ctx, Collector<Alert> out)
            throws Exception {
        AircraftState s = state.value();
        if (s == null) {
            s = new AircraftState();
        }
        PositionEvent e = en.event;
        if (e.eventTs <= s.lastTs) {
            return; // late within this aircraft: already past it
        }

        if (PositionThrottle.shouldEmit(s, e.eventTs, positionIntervalMs)) {
            ctx.output(POSITIONS, en);
        }
        Movement m = MovementDetector.onEvent(s, en);
        if (m != null) {
            ctx.output(MOVEMENTS, m);
        }
        for (Alert a : AlertRules.onEvent(s, en)) {
            alerts.inc();
            out.collect(a);
        }

        s.lastTs = e.eventTs;
        s.lastLat = e.lat;
        s.lastLon = e.lon;
        s.lastAltFt = e.altBaroFt;
        s.lastOverWater = en.overWater;
        s.lastFlight = e.flight != null ? e.flight : s.lastFlight;
        s.lastSquawk = e.squawk != null ? e.squawk : s.lastSquawk;
        s.lastCountry = en.countryCode;

        if (s.lostTimer != 0) {
            ctx.timerService().deleteEventTimeTimer(s.lostTimer);
        }
        s.lostTimer = e.eventTs + AlertRules.SIGNAL_LOST_AFTER_MS;
        ctx.timerService().registerEventTimeTimer(s.lostTimer);
        state.update(s);
    }

    @Override
    public void onTimer(long timestamp, OnTimerContext ctx, Collector<Alert> out) throws Exception {
        AircraftState s = state.value();
        if (s == null || timestamp != s.lostTimer) {
            return;
        }
        Alert a = AlertRules.signalLost(s, ctx.getCurrentKey(), timestamp);
        if (a != null) {
            alerts.inc();
            out.collect(a);
        }
        state.clear();
    }
}
