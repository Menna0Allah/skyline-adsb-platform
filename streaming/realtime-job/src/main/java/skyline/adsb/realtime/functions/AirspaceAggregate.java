package skyline.adsb.realtime.functions;

import org.apache.flink.api.common.functions.AggregateFunction;
import skyline.adsb.common.enrich.FlightPhase;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.realtime.model.AirspaceStat;

/**
 * Stage 2 of the airspace windows. Input = the latest position of each aircraft in one sliding
 * window (stage 1), all with the same country × band key, so every element is one aircraft.
 */
public class AirspaceAggregate
        implements AggregateFunction<EnrichedEvent, AirspaceAggregate.Acc, AirspaceStat> {

    private static final long serialVersionUID = 1L;

    /** Accumulator (Flink POJO). */
    public static class Acc {
        public String country;
        public String altBand;
        public long aircraft;
        public double gsSum;
        public long gsCount;
        public long climbing;
        public long descending;
        public long military;

        public Acc() {}
    }

    @Override
    public Acc createAccumulator() {
        return new Acc();
    }

    @Override
    public Acc add(EnrichedEvent en, Acc acc) {
        acc.country = countryKey(en);
        acc.altBand = en.altBand;
        acc.aircraft++;
        if (en.event.gsKt != null) {
            acc.gsSum += en.event.gsKt;
            acc.gsCount++;
        }
        if (FlightPhase.CLIMB.tag().equals(en.phase)) {
            acc.climbing++;
        } else if (FlightPhase.DESCENT.tag().equals(en.phase)) {
            acc.descending++;
        }
        if (en.event.isMilitary()) {
            acc.military++;
        }
        return acc;
    }

    @Override
    public AirspaceStat getResult(Acc acc) {
        AirspaceStat out = new AirspaceStat();
        out.country = acc.country;
        out.altBand = acc.altBand;
        out.aircraftCount = acc.aircraft;
        out.avgGsKt = acc.gsCount == 0 ? null : acc.gsSum / acc.gsCount;
        out.climbing = acc.climbing;
        out.descending = acc.descending;
        out.military = acc.military;
        return out;
    }

    @Override
    public Acc merge(Acc a, Acc b) {
        a.country = a.country != null ? a.country : b.country;
        a.altBand = a.altBand != null ? a.altBand : b.altBand;
        a.aircraft += b.aircraft;
        a.gsSum += b.gsSum;
        a.gsCount += b.gsCount;
        a.climbing += b.climbing;
        a.descending += b.descending;
        a.military += b.military;
        return a;
    }

    /** Country code, or {@link AirspaceStat#WATER} over water. */
    public static String countryKey(EnrichedEvent en) {
        return en.countryCode != null ? en.countryCode : AirspaceStat.WATER;
    }
}
