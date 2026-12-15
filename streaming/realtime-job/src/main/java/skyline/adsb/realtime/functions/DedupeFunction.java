package skyline.adsb.realtime.functions;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.MapState;
import org.apache.flink.api.common.state.MapStateDescriptor;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.metrics.Counter;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.LastPosition;
import skyline.adsb.realtime.rules.DedupeRule;

/**
 * Step 4 of ARCHITECTURE §3.3, keyed by {@code hex}: drops an event when its {@code event_id} was
 * already seen for this aircraft, or when it is a near duplicate of the last kept event (option B,
 * ADR-0010). Both states expire after {@code ttl} without updates. Metrics: {@code
 * dedupeDroppedId}, {@code dedupeDroppedNear}.
 */
public class DedupeFunction extends KeyedProcessFunction<String, PositionEvent, PositionEvent> {

    private static final long serialVersionUID = 1L;

    private final Duration ttl;
    private final long nearDuplicateMs;

    private transient MapState<String, Boolean> seenIds;
    private transient ValueState<LastPosition> lastKept;
    private transient Counter droppedId;
    private transient Counter droppedNear;

    public DedupeFunction(Duration ttl, long nearDuplicateMs) {
        this.ttl = ttl;
        this.nearDuplicateMs = nearDuplicateMs;
    }

    @Override
    public void open(OpenContext ctx) {
        StateTtlConfig ttlConfig =
                StateTtlConfig.newBuilder(ttl)
                        .setUpdateType(StateTtlConfig.UpdateType.OnCreateAndWrite)
                        .setStateVisibility(StateTtlConfig.StateVisibility.NeverReturnExpired)
                        .build();
        MapStateDescriptor<String, Boolean> ids =
                new MapStateDescriptor<>("seen-event-ids", String.class, Boolean.class);
        ids.enableTimeToLive(ttlConfig);
        ValueStateDescriptor<LastPosition> last =
                new ValueStateDescriptor<>("last-kept-position", LastPosition.class);
        last.enableTimeToLive(ttlConfig);

        seenIds = getRuntimeContext().getMapState(ids);
        lastKept = getRuntimeContext().getState(last);
        droppedId = getRuntimeContext().getMetricGroup().counter("dedupeDroppedId");
        droppedNear = getRuntimeContext().getMetricGroup().counter("dedupeDroppedNear");
    }

    @Override
    public void processElement(PositionEvent e, Context ctx, Collector<PositionEvent> out)
            throws Exception {
        if (seenIds.contains(e.eventId)) {
            droppedId.inc();
            return;
        }
        seenIds.put(e.eventId, Boolean.TRUE);
        if (DedupeRule.isNearDuplicate(lastKept.value(), e, nearDuplicateMs)) {
            droppedNear.inc();
            return;
        }
        lastKept.update(new LastPosition(e.lat, e.lon, e.eventTs));
        out.collect(e);
    }
}
