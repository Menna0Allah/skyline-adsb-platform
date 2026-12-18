package skyline.adsb.realtime.output;

import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.common.model.PositionEvent;
import skyline.adsb.realtime.model.AirspaceStat;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.IngestStat;
import skyline.adsb.realtime.model.Movement;
import skyline.adsb.sinks.influx.LineProtocol;

/**
 * Line-protocol points for bucket {@code adsb_live} (ARCHITECTURE §3.8, DATA_CONTRACTS §8).
 * Timestamps are deterministic (window end or event time), so a point re-sent after a restart
 * overwrites itself instead of being counted twice.
 */
public final class InfluxPoints {

    private InfluxPoints() {}

    public static String airspace(AirspaceStat s) {
        return LineProtocol.measurement("airspace")
                .tag("country", s.country)
                .tag("alt_band", s.altBand)
                .field("aircraft_count", s.aircraftCount)
                .field("avg_gs_kt", s.avgGsKt)
                .field("climbing", s.climbing)
                .field("descending", s.descending)
                .field("military", s.military)
                .timestampMs(s.windowEnd)
                .build();
    }

    public static String position(EnrichedEvent en) {
        PositionEvent e = en.event;
        return LineProtocol.measurement("aircraft_position")
                .tag("hex", e.hex)
                .tag("alt_band", en.altBand)
                .field("lat", e.lat)
                .field("lon", e.lon)
                .field("alt_ft", e.altBaroFt)
                .field("gs_kt", e.gsKt)
                .field("track_deg", e.trackDeg)
                .field("callsign", e.flight)
                .field("squawk", e.squawk)
                .field("country", en.countryCode)
                .field("airline", en.airlineName)
                .field("aircraft_type", e.aircraftType)
                .timestampMs(e.eventTs)
                .build();
    }

    public static String movement(Movement m) {
        return LineProtocol.measurement("airport_movements")
                .tag("airport_icao", m.airportCode)
                .tag("direction", m.direction)
                // Different aircraft can move at the same airport in the same millisecond.
                // Keep hex as a field for existing readers; a separate tag makes identity unique.
                .tag("aircraft_hex", m.hex)
                .field("count", 1L)
                .field("hex", m.hex)
                .field("callsign", m.flight)
                .timestampMs(m.eventTs)
                .build();
    }

    public static String alert(Alert a) {
        return LineProtocol.measurement("alerts")
                .tag("type", a.type)
                .tag("severity", a.severity)
                .tag("hex", a.hex)
                .field("value", 1L)
                .field("lat", a.lat)
                .field("lon", a.lon)
                .field("alt_ft", a.altFt)
                .field("callsign", a.flight)
                .field("squawk", a.squawk)
                .field("message", a.message)
                .timestampMs(a.eventTs)
                .build();
    }

    public static String ingestion(IngestStat s) {
        return LineProtocol.measurement("ingestion")
                .tag("source", s.source)
                .field("events_in", s.eventsIn)
                .field("dlq_count", s.dlqCount)
                .timestampMs(s.windowEnd)
                .build();
    }
}
