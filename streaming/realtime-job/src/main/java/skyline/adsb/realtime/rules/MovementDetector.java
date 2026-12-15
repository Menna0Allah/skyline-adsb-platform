package skyline.adsb.realtime.rules;

import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.realtime.model.AircraftState;
import skyline.adsb.realtime.model.Movement;

/**
 * Take-offs and landings (ARCHITECTURE §3.3 step 6, {@code airport_movements}): a change of {@code
 * on_ground} near an airport. Ground → air = departure, air → ground = arrival. The airport is the
 * nearest one within 15 km of the current position, else of the previous one.
 *
 * <p>Limitation: sources without a ground flag (some MLAT tracks) produce no movements.
 */
public final class MovementDetector {

    private MovementDetector() {}

    /** Updates {@code s}; returns a movement or {@code null}. Call before updating lastTs. */
    public static Movement onEvent(AircraftState s, EnrichedEvent en) {
        Movement m = null;
        if (s.lastOnGroundKnown && s.lastOnGround != en.event.onGround) {
            String airport = en.airportCode != null ? en.airportCode : s.lastAirport;
            if (airport != null) {
                m =
                        new Movement(
                                airport,
                                en.event.onGround ? Movement.ARRIVAL : Movement.DEPARTURE,
                                en.event.hex,
                                en.event.flight,
                                en.event.eventTs);
            }
        }
        s.lastOnGroundKnown = true;
        s.lastOnGround = en.event.onGround;
        s.lastAirport = en.airportCode;
        return m;
    }
}
