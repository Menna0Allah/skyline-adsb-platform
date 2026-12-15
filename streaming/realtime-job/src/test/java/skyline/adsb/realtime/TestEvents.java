package skyline.adsb.realtime;

import skyline.adsb.common.enrich.AltBand;
import skyline.adsb.common.enrich.FlightPhase;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.common.parse.EventIds;

/** Small builder for events used by the rule tests. */
public final class TestEvents {

    public static final long T0 = 1_797_300_000_000L;

    private final PositionEvent e = new PositionEvent();
    private String country = "EGY";
    private boolean overWater;
    private String airport;

    private TestEvents(String hex, long ts) {
        e.schemaVersion = 1;
        e.hex = hex;
        e.flight = "MSR967";
        e.lat = 30.0;
        e.lon = 31.0;
        e.altBaroFt = 36_000;
        e.gsKt = 450.0;
        e.trackDeg = 10.0;
        e.baroRateFpm = 0;
        e.squawk = "3402";
        e.sourceType = "adsb_icao";
        e.eventTs = ts;
        e.ingestTs = ts;
        e.source = "replay";
    }

    public static TestEvents at(long ts) {
        return new TestEvents("010246", ts);
    }

    public TestEvents hex(String v) {
        e.hex = v;
        return this;
    }

    public TestEvents squawk(String v) {
        e.squawk = v;
        return this;
    }

    public TestEvents rate(Integer v) {
        e.baroRateFpm = v;
        return this;
    }

    public TestEvents alt(Integer v) {
        e.altBaroFt = v;
        return this;
    }

    public TestEvents track(Double v) {
        e.trackDeg = v;
        return this;
    }

    public TestEvents gs(Double v) {
        e.gsKt = v;
        return this;
    }

    public TestEvents ground(boolean v) {
        e.onGround = v;
        if (v) {
            e.altBaroFt = 0;
        }
        return this;
    }

    public TestEvents pos(double lat, double lon) {
        e.lat = lat;
        e.lon = lon;
        return this;
    }

    public TestEvents military() {
        e.dbFlags = 1;
        return this;
    }

    public TestEvents overWater() {
        overWater = true;
        country = null;
        return this;
    }

    public TestEvents airport(String code) {
        airport = code;
        return this;
    }

    public PositionEvent event() {
        e.eventId = EventIds.compute(e.hex, e.eventTs, e.lat, e.lon);
        return e;
    }

    /** Enriched like the real Enricher would, with the chosen country / airport. */
    public EnrichedEvent enriched() {
        EnrichedEvent en = new EnrichedEvent();
        en.event = event();
        en.countryCode = country;
        en.overWater = overWater;
        en.airportCode = airport;
        en.altBand = AltBand.of(e.altBaroFt, e.onGround).tag();
        en.phase = FlightPhase.of(e.baroRateFpm, e.onGround).tag();
        return en;
    }
}
