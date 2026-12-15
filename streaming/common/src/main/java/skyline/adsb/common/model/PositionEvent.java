package skyline.adsb.common.model;

import java.util.Objects;

/**
 * One aircraft position, event schema v1 (docs/DATA_CONTRACTS.md §3.1).
 *
 * <p>A Flink POJO: public no-arg constructor and public fields, so Flink serializes it with its
 * fast POJO serializer instead of Kryo. Field names are the camelCase form of the JSON names.
 * Nullable JSON fields use boxed types ({@code Integer}, {@code Double}, {@code Long}).
 */
public class PositionEvent {

    /** {@code db_flags} bit for military aircraft. */
    public static final int DB_FLAG_MILITARY = 1;

    public int schemaVersion;
    public String eventId;
    public String hex;
    public String flight;
    public String registration;
    public String aircraftType;
    public String category;
    public Integer dbFlags;
    public double lat;
    public double lon;
    public Integer altBaroFt;
    public boolean onGround;
    public Double gsKt;
    public Double trackDeg;
    public Integer baroRateFpm;
    public String squawk;
    public String emergency;
    public String sourceType;
    public long eventTs;
    public long ingestTs;
    public String source;
    public Long sourceEventTs;

    public PositionEvent() {}

    /** True when the adsb.lol database marks the aircraft as military ({@code db_flags & 1}). */
    public boolean isMilitary() {
        return dbFlags != null && (dbFlags & DB_FLAG_MILITARY) != 0;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof PositionEvent)) {
            return false;
        }
        PositionEvent e = (PositionEvent) o;
        return schemaVersion == e.schemaVersion
                && Double.compare(lat, e.lat) == 0
                && Double.compare(lon, e.lon) == 0
                && onGround == e.onGround
                && eventTs == e.eventTs
                && ingestTs == e.ingestTs
                && Objects.equals(eventId, e.eventId)
                && Objects.equals(hex, e.hex)
                && Objects.equals(flight, e.flight)
                && Objects.equals(registration, e.registration)
                && Objects.equals(aircraftType, e.aircraftType)
                && Objects.equals(category, e.category)
                && Objects.equals(dbFlags, e.dbFlags)
                && Objects.equals(altBaroFt, e.altBaroFt)
                && Objects.equals(gsKt, e.gsKt)
                && Objects.equals(trackDeg, e.trackDeg)
                && Objects.equals(baroRateFpm, e.baroRateFpm)
                && Objects.equals(squawk, e.squawk)
                && Objects.equals(emergency, e.emergency)
                && Objects.equals(sourceType, e.sourceType)
                && Objects.equals(source, e.source)
                && Objects.equals(sourceEventTs, e.sourceEventTs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(eventId, hex, eventTs);
    }

    @Override
    public String toString() {
        return "PositionEvent{hex="
                + hex
                + ", flight="
                + flight
                + ", eventTs="
                + eventTs
                + ", lat="
                + lat
                + ", lon="
                + lon
                + ", altBaroFt="
                + altBaroFt
                + ", eventId="
                + eventId
                + '}';
    }
}
