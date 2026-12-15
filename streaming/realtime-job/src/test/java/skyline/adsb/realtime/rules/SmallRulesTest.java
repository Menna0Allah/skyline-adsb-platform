package skyline.adsb.realtime.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static skyline.adsb.realtime.TestEvents.T0;

import org.junit.jupiter.api.Test;
import skyline.adsb.realtime.TestEvents;
import skyline.adsb.realtime.model.AircraftState;
import skyline.adsb.realtime.model.LastPosition;
import skyline.adsb.realtime.model.Movement;

/** Dedupe option B, airport movements and the map position throttle. */
class SmallRulesTest {

    // --- dedupe option B --------------------------------------------------------------------

    @Test
    void sameSpotWithinTwoSecondsIsANearDuplicate() {
        LastPosition last = new LastPosition(30.0, 31.0, T0);
        // the live-API case from DATA_CONTRACTS §1.5: 1 ms apart
        assertThat(
                        DedupeRule.isNearDuplicate(
                                last, TestEvents.at(T0 - 1).pos(30.0, 31.0).event(), 2_000))
                .isTrue();
        assertThat(
                        DedupeRule.isNearDuplicate(
                                last, TestEvents.at(T0 + 2_000).pos(30.0, 31.0).event(), 2_000))
                .isTrue();
    }

    @Test
    void movedOrLaterIsNotADuplicate() {
        LastPosition last = new LastPosition(30.0, 31.0, T0);
        assertThat(
                        DedupeRule.isNearDuplicate(
                                last, TestEvents.at(T0 + 2_001).pos(30.0, 31.0).event(), 2_000))
                .isFalse();
        assertThat(
                        DedupeRule.isNearDuplicate(
                                last, TestEvents.at(T0 + 1).pos(30.000001, 31.0).event(), 2_000))
                .isFalse();
        assertThat(DedupeRule.isNearDuplicate(null, TestEvents.at(T0).event(), 2_000)).isFalse();
    }

    // --- airport movements ------------------------------------------------------------------

    @Test
    void takeOffAndLanding() {
        AircraftState s = new AircraftState();
        assertThat(
                        MovementDetector.onEvent(
                                s, TestEvents.at(T0).ground(true).airport("HECA").enriched()))
                .isNull(); // first report: nothing to compare with
        assertThat(
                        MovementDetector.onEvent(
                                s,
                                TestEvents.at(T0 + 5_000).ground(true).airport("HECA").enriched()))
                .isNull();

        Movement dep =
                MovementDetector.onEvent(
                        s,
                        TestEvents.at(T0 + 10_000)
                                .ground(false)
                                .alt(500)
                                .airport("HECA")
                                .enriched());
        assertThat(dep.direction).isEqualTo(Movement.DEPARTURE);
        assertThat(dep.airportCode).isEqualTo("HECA");
        assertThat(dep.hex).isEqualTo("010246");
        assertThat(dep.eventTs).isEqualTo(T0 + 10_000);

        Movement arr =
                MovementDetector.onEvent(
                        s, TestEvents.at(T0 + 3_600_000).ground(true).airport("LCLK").enriched());
        assertThat(arr.direction).isEqualTo(Movement.ARRIVAL);
        assertThat(arr.airportCode).isEqualTo("LCLK");
    }

    @Test
    void usesThePreviousAirportWhenTheNewPositionHasNone() {
        AircraftState s = new AircraftState();
        MovementDetector.onEvent(s, TestEvents.at(T0).ground(true).airport("HEBA").enriched());
        Movement dep =
                MovementDetector.onEvent(
                        s, TestEvents.at(T0 + 60_000).ground(false).alt(3_000).enriched());
        assertThat(dep.airportCode).isEqualTo("HEBA");
    }

    @Test
    void noAirportNoMovement() {
        AircraftState s = new AircraftState();
        MovementDetector.onEvent(s, TestEvents.at(T0).ground(true).enriched());
        assertThat(MovementDetector.onEvent(s, TestEvents.at(T0 + 5_000).ground(false).enriched()))
                .isNull();
    }

    // --- map position throttle --------------------------------------------------------------

    @Test
    void atMostOnePositionPerInterval() {
        AircraftState s = new AircraftState();
        assertThat(PositionThrottle.shouldEmit(s, T0, 5_000)).isTrue();
        assertThat(PositionThrottle.shouldEmit(s, T0 + 1_000, 5_000)).isFalse();
        assertThat(PositionThrottle.shouldEmit(s, T0 + 4_999, 5_000)).isFalse();
        assertThat(PositionThrottle.shouldEmit(s, T0 + 5_000, 5_000)).isTrue();
        assertThat(PositionThrottle.shouldEmit(s, T0 + 9_000, 5_000)).isFalse();
    }
}
