package skyline.adsb.realtime.functions;

import org.apache.flink.api.common.functions.ReduceFunction;
import skyline.adsb.common.model.EnrichedEvent;

/** Keeps the event with the latest {@code event_ts} (per aircraft, per window). */
public class LatestEvent implements ReduceFunction<EnrichedEvent> {

    private static final long serialVersionUID = 1L;

    @Override
    public EnrichedEvent reduce(EnrichedEvent a, EnrichedEvent b) {
        return b.event.eventTs >= a.event.eventTs ? b : a;
    }
}
