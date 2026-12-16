package skyline.adsb.realtime.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.within;
import static skyline.adsb.realtime.TestEvents.T0;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import skyline.adsb.common.model.EnrichedEvent;
import skyline.adsb.realtime.TestEvents;
import skyline.adsb.realtime.model.AircraftState;
import skyline.adsb.realtime.model.Alert;

class AlertRulesTest {

    private final AircraftState s = new AircraftState();

    private List<Alert> feed(EnrichedEvent en) {
        return AlertRules.onEvent(s, en);
    }

    private static List<String> types(List<Alert> alerts) {
        return alerts.stream().map(a -> a.type).toList();
    }

    // --- emergency squawk -------------------------------------------------------------------

    @Test
    void emergencySquawkAlertsOncePerEpisode() {
        assertThat(feed(TestEvents.at(T0).squawk("3402").enriched())).isEmpty();

        List<Alert> first = feed(TestEvents.at(T0 + 5_000).squawk("7700").enriched());
        assertThat(types(first)).containsExactly("squawk_7700");
        Alert a = first.get(0);
        assertThat(a.severity).isEqualTo("critical");
        assertThat(a.hex).isEqualTo("010246");
        assertThat(a.flight).isEqualTo("MSR967");
        assertThat(a.eventTs).isEqualTo(T0 + 5_000);
        assertThat(a.message).contains("7700").contains("general emergency");
        assertThat(a.alertId).hasSize(40);

        assertThat(feed(TestEvents.at(T0 + 10_000).squawk("7700").enriched())).isEmpty();
        assertThat(feed(TestEvents.at(T0 + 15_000).squawk(null).enriched())).isEmpty();
        assertThat(types(feed(TestEvents.at(T0 + 20_000).squawk("7600").enriched())))
                .containsExactly("squawk_7600");
        assertThat(feed(TestEvents.at(T0 + 25_000).squawk("1200").enriched())).isEmpty();
        assertThat(types(feed(TestEvents.at(T0 + 30_000).squawk("7700").enriched())))
                .containsExactly("squawk_7700");
        assertThat(types(feed(TestEvents.at(T0 + 35_000).hex("abcdef").squawk("7500").enriched())))
                .containsExactly("squawk_7500");
    }

    // --- rapid descent ----------------------------------------------------------------------

    @Test
    void rapidDescentNeedsTwoReportsAndAlertsOnce() {
        assertThat(feed(TestEvents.at(T0).rate(-6000).enriched())).isEmpty();
        List<Alert> second = feed(TestEvents.at(T0 + 5_000).rate(-6000).alt(35_500).enriched());
        assertThat(types(second)).containsExactly("rapid_descent");
        assertThat(second.get(0).severity).isEqualTo("warning");
        assertThat(second.get(0).message).contains("-6000 fpm").contains("35500 ft");
        assertThat(feed(TestEvents.at(T0 + 10_000).rate(-6000).enriched())).isEmpty();
    }

    /** Jumpy altitudes alternate fast and normal rates (seen in real traffic): one alert. */
    @Test
    void rapidDescentHasTenMinuteCooldown() {
        long ts = T0;
        int alerts = 0;
        for (int i = 0; i < 40; i++, ts += 5_000) { // 200 s of -9000, -9000, +2000, ...
            int rate = i % 3 == 2 ? 2000 : -9000;
            alerts += feed(TestEvents.at(ts).rate(rate).enriched()).size();
        }
        assertThat(alerts).isEqualTo(1);

        long afterCooldown = T0 + 5_000 + AlertRules.RAPID_DESCENT_COOLDOWN_MS;
        feed(TestEvents.at(afterCooldown).rate(-500).enriched());
        assertThat(feed(TestEvents.at(afterCooldown + 5_000).rate(-5500).enriched())).isEmpty();
        assertThat(types(feed(TestEvents.at(afterCooldown + 10_000).rate(-5500).enriched())))
                .containsExactly("rapid_descent");
    }

    @Test
    void exactlyMinus5000IsNotRapid() {
        feed(TestEvents.at(T0).rate(-5000).enriched());
        assertThat(feed(TestEvents.at(T0 + 5_000).rate(-5000).enriched())).isEmpty();
    }

    @Test
    void oneSpikeBetweenNormalReportsIsNotRapid() {
        feed(TestEvents.at(T0).rate(-7000).enriched());
        feed(TestEvents.at(T0 + 5_000).rate(-1000).enriched());
        assertThat(feed(TestEvents.at(T0 + 10_000).rate(-7000).enriched())).isEmpty();
    }

    // --- holding pattern --------------------------------------------------------------------

    /** The demo racetrack: report every 5 s, 60 s straight, 60 s turning right at 3°/s. */
    private List<Alert> flyRacetrack(int seconds, long start, int altFt) {
        List<Alert> all = new ArrayList<>();
        double track = 230;
        for (int t = 0; t <= seconds; t += 5) {
            all.addAll(
                    feed(
                            TestEvents.at(start + t * 1000L)
                                    .alt(altFt)
                                    .gs(220.0)
                                    .track(track)
                                    .enriched()));
            boolean turning = (t % 120) >= 60;
            if (turning) {
                track = (track + 15) % 360;
            }
        }
        return all;
    }

    @Test
    void holdingPatternIsDetectedOnceWithinItsCooldown() {
        List<Alert> alerts = flyRacetrack(720, T0, 15_000);
        assertThat(types(alerts)).containsExactly("holding");
        Alert a = alerts.get(0);
        assertThat(a.severity).isEqualTo("info");
        assertThat(a.message).contains("right turns").contains("15000 ft");
        // 360° are done after the 2nd turn, i.e. ~4 min in
        assertThat(a.eventTs - T0).isBetween(200_000L, 260_000L);
    }

    @Test
    void straightFlightAndGentleWeavingAreNotHolding() {
        double track = 90;
        for (int t = 0; t <= 600; t += 5) {
            track = track == 90 ? 100 : 90; // ±10° wiggle cancels out
            assertThat(
                            feed(
                                    TestEvents.at(T0 + t * 1000L)
                                            .alt(15_000)
                                            .gs(220.0)
                                            .track(track)
                                            .enriched()))
                    .isEmpty();
        }
    }

    @Test
    void changingAltitudeBandResetsTheTurnCount() {
        double track = 0;
        List<Alert> all = new ArrayList<>();
        for (int i = 0; i < 40; i++) { // 40 × 15° = 600° of turning...
            int alt = i < 20 ? 15_000 : 27_000; // ...but split over two bands (300° each)
            all.addAll(
                    feed(
                            TestEvents.at(T0 + i * 5_000L)
                                    .alt(alt)
                                    .gs(220.0)
                                    .track(track)
                                    .enriched()));
            track = (track + 15) % 360;
        }
        assertThat(all).isEmpty();
    }

    @Test
    void reportGapsBreakTheTurn() {
        double track = 0;
        List<Alert> all = new ArrayList<>();
        for (int i = 0; i < 40; i++) {
            long ts = T0 + i * 5_000L + (i >= 20 ? 120_000L : 0); // a 2 min gap in the middle
            all.addAll(feed(TestEvents.at(ts).alt(15_000).gs(220.0).track(track).enriched()));
            track = (track + 15) % 360;
        }
        assertThat(all).isEmpty();
    }

    @Test
    void signedTurnWrapsAround() {
        assertThat(AlertRules.signedTurn(350, 10)).isCloseTo(20, within(1e-9));
        assertThat(AlertRules.signedTurn(10, 350)).isCloseTo(-20, within(1e-9));
        assertThat(AlertRules.signedTurn(0, 180)).isCloseTo(180, within(1e-9));
        assertThat(AlertRules.signedTurn(180, 0)).isCloseTo(180, within(1e-9));
        assertThat(AlertRules.signedTurn(90, 90)).isZero();
    }

    // --- signal lost ------------------------------------------------------------------------

    private AircraftState lastSeen(int alt, boolean overWater, boolean onGround) {
        AircraftState st = new AircraftState();
        st.lastAltFt = alt;
        st.lastOverWater = overWater;
        st.lastOnGroundKnown = true;
        st.lastOnGround = onGround;
        st.lastLat = 32.6;
        st.lastLon = 30.2;
        st.lastFlight = "DEMODSC1";
        return st;
    }

    @Test
    void signalLostOverWaterAtAltitude() {
        Alert a = AlertRules.signalLost(lastSeen(17_000, true, false), "017ff2", T0);
        assertThat(a.type).isEqualTo("signal_lost");
        assertThat(a.severity).isEqualTo("info");
        assertThat(a.hex).isEqualTo("017ff2");
        assertThat(a.flight).isEqualTo("DEMODSC1");
        assertThat(a.eventTs).isEqualTo(T0);
        assertThat(a.message).contains("17000 ft");
    }

    @Test
    void noSignalLostOverLandLowOrOnGround() {
        assertThat(AlertRules.signalLost(lastSeen(17_000, false, false), "a", T0)).isNull();
        assertThat(AlertRules.signalLost(lastSeen(9_000, true, false), "a", T0)).isNull();
        assertThat(AlertRules.signalLost(lastSeen(0, true, true), "a", T0)).isNull();
        AircraftState unknownAlt = lastSeen(0, true, false);
        unknownAlt.lastAltFt = null;
        assertThat(AlertRules.signalLost(unknownAlt, "a", T0)).isNull();
    }

    @Test
    void alertIdsAreDeterministic() {
        assertThat(AlertRules.alertId("holding", "abc123", 1L))
                .isEqualTo(AlertRules.alertId("holding", "abc123", 1L))
                .isNotEqualTo(AlertRules.alertId("holding", "abc123", 2L))
                .matches("^[0-9a-f]{40}$");
    }
}
