package skyline.adsb.realtime.rules;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static skyline.adsb.realtime.TestEvents.T0;

import java.util.ArrayList;
import java.util.List;
import org.junit.jupiter.api.Test;
import skyline.adsb.realtime.TestEvents;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.FlightSession;
import skyline.adsb.realtime.model.HBaseAircraftState;
import skyline.adsb.sinks.hbase.HBaseRow;

/** Row keys, flight sessions and the HBase rows of one aircraft (task 4.3, ADR-0011). */
class HBaseStateRulesTest {

    private static final String AIRCRAFT = "adsb:aircraft";
    private static final String FLIGHTS = "adsb:flights";
    private static final long MIN = 60_000L;

    /** State row every 10 s, flight row every 60 s, gap 20 min. */
    private final HBaseStateRules rules =
            new HBaseStateRules(AIRCRAFT, FLIGHTS, 10_000, 60_000, 20 * MIN);

    // --- row keys --------------------------------------------------------------------------------

    @Test
    void flightKeysSortNewestFirstAndRoundTrip() {
        String older = RowKeys.flight("4b1814", T0);
        String newer = RowKeys.flight("4b1814", T0 + 1);

        assertThat(older).startsWith("4b1814#").hasSize(6 + 1 + 19);
        assertThat(newer.compareTo(older)).isNegative(); // newest first in a prefix scan
        assertThat(RowKeys.flightStartTs(older)).isEqualTo(T0);
        assertThat(RowKeys.flight("4b1814", T0)).isEqualTo(older); // deterministic
        assertThat(RowKeys.flight("4b1814", 0)).endsWith("#" + Long.MAX_VALUE);
        assertThat(RowKeys.flightPrefix("4b1814")).isEqualTo("4b1814#");
        assertThatThrownBy(() -> RowKeys.flight("x", -1))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void keysOfDifferentLengthsStillSortByTime() {
        // the 19-digit padding keeps text order = number order for any start time
        String a = RowKeys.flight("010246", 1_000L);
        String b = RowKeys.flight("010246", 1_797_300_000_000L);
        assertThat(a).hasSameSizeAs(b);
        assertThat(b.compareTo(a)).isNegative();
    }

    // --- flight sessions -------------------------------------------------------------------------

    @Test
    void takeOffFromHecaLandingAtLlbg() {
        FlightSession f =
                FlightSessionizer.start(TestEvents.at(T0).ground(true).airport("HECA").enriched());
        assertThat(f.origin).isEqualTo("HECA");

        FlightSessionizer.update(f, TestEvents.at(T0 + MIN).alt(2_000).airport("HECA").enriched());
        FlightSessionizer.update(f, TestEvents.at(T0 + 10 * MIN).alt(36_000).enriched());
        assertThat(FlightSessionizer.destination(f)).isNull(); // climbed away from HECA
        FlightSessionizer.update(
                f, TestEvents.at(T0 + 50 * MIN).alt(2_500).airport("LLBG").enriched());
        FlightSessionizer.update(
                f, TestEvents.at(T0 + 55 * MIN).ground(true).airport("LLBG").enriched());

        assertThat(FlightSessionizer.destination(f)).isEqualTo("LLBG");
        assertThat(f.maxAltFt).isEqualTo(36_000);
        assertThat(f.positions).isEqualTo(5);
        assertThat(f.startTs).isEqualTo(T0);
        assertThat(f.lastTs).isEqualTo(T0 + 55 * MIN);
        assertThat(f.callsign).isEqualTo("MSR967");
    }

    @Test
    void flightFirstSeenInCruiseHasNoOrigin() {
        FlightSession f = FlightSessionizer.start(TestEvents.at(T0).airport("HECA").enriched());
        assertThat(f.origin).isNull(); // 36,000 ft over an airport is not a departure
        assertThat(FlightSessionizer.gapExceeded(f, T0 + 20 * MIN, 20 * MIN)).isFalse();
        assertThat(FlightSessionizer.gapExceeded(f, T0 + 20 * MIN + 1, 20 * MIN)).isTrue();
    }

    // --- rows of one aircraft --------------------------------------------------------------------

    @Test
    void firstReportWritesStateAndAnActiveFlight() {
        HBaseAircraftState s = new HBaseAircraftState();
        List<HBaseRow> rows =
                rules.onPosition(
                        s, TestEvents.at(T0).hex("4b1814").ground(true).airport("HECA").enriched());

        assertThat(rows).hasSize(2);
        HBaseRow state = rows.get(0);
        assertThat(state.table).isEqualTo(AIRCRAFT);
        assertThat(state.rowKey).isEqualTo("4b1814");
        assertThat(state.timestamp).isEqualTo(T0);
        assertThat(state.get("s", "on_ground")).isEqualTo("true");
        assertThat(state.get("s", "callsign")).isEqualTo("MSR967");
        assertThat(state.get("s", "flight_start_ts")).isEqualTo(Long.toString(T0));
        assertThat(state.get("c", "positions_today")).isEqualTo("1");

        HBaseRow flight = rows.get(1);
        assertThat(flight.table).isEqualTo(FLIGHTS);
        assertThat(flight.rowKey).isEqualTo(RowKeys.flight("4b1814", T0));
        assertThat(flight.get("f", "status")).isEqualTo("active");
        assertThat(flight.get("f", "origin")).isEqualTo("HECA");
        assertThat(flight.get("f", "destination")).isNull();
    }

    @Test
    void stateAndFlightRowsAreThrottledButCountersCountEveryReport() {
        HBaseAircraftState s = new HBaseAircraftState();
        List<HBaseRow> all = new ArrayList<>();
        for (int sec = 0; sec <= 120; sec += 5) { // 25 reports
            all.addAll(rules.onPosition(s, TestEvents.at(T0 + sec * 1000L).enriched()));
        }
        long stateRows = all.stream().filter(r -> r.table.equals(AIRCRAFT)).count();
        long flightRows = all.stream().filter(r -> r.table.equals(FLIGHTS)).count();

        assertThat(stateRows).isEqualTo(13); // 0, 10, 20 … 120 s
        assertThat(flightRows).isEqualTo(3); // 0, 60, 120 s
        assertThat(s.positionsToday).isEqualTo(25);
        assertThat(all.stream().filter(r -> r.table.equals(FLIGHTS)).map(r -> r.rowKey).distinct())
                .hasSize(1); // one flight, one key
    }

    @Test
    void olderReportsAreIgnored() {
        HBaseAircraftState s = new HBaseAircraftState();
        rules.onPosition(s, TestEvents.at(T0 + 10_000).enriched());

        assertThat(rules.onPosition(s, TestEvents.at(T0).enriched())).isNull();
        assertThat(rules.onPosition(s, TestEvents.at(T0 + 10_000).enriched())).isNull();
        assertThat(s.positionsToday).isEqualTo(1);
    }

    @Test
    void gapClosesTheFlightAndStartsANewOne() {
        HBaseAircraftState s = new HBaseAircraftState();
        rules.onPosition(s, TestEvents.at(T0).enriched());
        rules.onPosition(s, TestEvents.at(T0 + 5 * MIN).enriched());

        // timer path: the gap timer fires
        HBaseRow closed = rules.onGap(s, "010246");
        assertThat(closed.rowKey).isEqualTo(RowKeys.flight("010246", T0));
        assertThat(closed.get("f", "status")).isEqualTo("closed");
        assertThat(closed.get("f", "end_ts")).isEqualTo(Long.toString(T0 + 5 * MIN));
        assertThat(closed.get("f", "duration_s")).isEqualTo("300");
        assertThat(closed.timestamp).isEqualTo(T0 + 5 * MIN + 1); // newer than any active version
        assertThat(rules.onGap(s, "010246")).isNull(); // nothing open any more

        List<HBaseRow> next = rules.onPosition(s, TestEvents.at(T0 + 40 * MIN).enriched());
        assertThat(next)
                .anySatisfy(
                        r ->
                                assertThat(r.rowKey)
                                        .isEqualTo(RowKeys.flight("010246", T0 + 40 * MIN)));

        // data path: a gap seen in the reports before the timer fired
        List<HBaseRow> afterGap = rules.onPosition(s, TestEvents.at(T0 + 70 * MIN).enriched());
        assertThat(afterGap.stream().filter(r -> "closed".equals(r.get("f", "status"))))
                .singleElement()
                .satisfies(
                        r ->
                                assertThat(r.rowKey)
                                        .isEqualTo(RowKeys.flight("010246", T0 + 40 * MIN)));
        assertThat(s.flight.startTs).isEqualTo(T0 + 70 * MIN);
    }

    @Test
    void countersResetAtUtcMidnight() {
        long beforeMidnight = 1_797_379_199_000L; // 2026-12-15T23:59:59Z
        HBaseAircraftState s = new HBaseAircraftState();
        rules.onPosition(s, TestEvents.at(beforeMidnight - 1_000).enriched());
        rules.onPosition(s, TestEvents.at(beforeMidnight).enriched());
        assertThat(s.day).isEqualTo("2026-12-15");
        assertThat(s.positionsToday).isEqualTo(2);

        rules.onPosition(s, TestEvents.at(beforeMidnight + 2_000).enriched());
        assertThat(s.day).isEqualTo("2026-12-16");
        assertThat(s.positionsToday).isEqualTo(1);
    }

    @Test
    void alertsCountPerDayAtTheAlertsOwnTime() {
        HBaseAircraftState s = new HBaseAircraftState();
        rules.onPosition(s, TestEvents.at(T0 + MIN).enriched());

        // an alert may arrive after later reports: its cells still carry its own event time
        HBaseRow first = rules.onAlert(s, alert("squawk_7700", T0 + 30_000));
        assertThat(first.timestamp).isEqualTo(T0 + 30_000);
        assertThat(first.get("c", "alerts_today")).isEqualTo("1");
        assertThat(first.get("c", "last_alert_type")).isEqualTo("squawk_7700");
        assertThat(first.cells).allSatisfy((k, v) -> assertThat(k).startsWith("c:"));

        HBaseRow second = rules.onAlert(s, alert("signal_lost", T0 + 2 * MIN));
        assertThat(second.timestamp).isEqualTo(T0 + 2 * MIN);
        assertThat(second.get("c", "alerts_today")).isEqualTo("2");
    }

    @Test
    void sameReportsGiveTheSameRows() {
        assertThat(replay()).isEqualTo(replay());
    }

    private List<HBaseRow> replay() {
        HBaseAircraftState s = new HBaseAircraftState();
        List<HBaseRow> rows = new ArrayList<>();
        for (int sec = 0; sec <= 600; sec += 7) {
            rows.addAll(
                    rules.onPosition(
                            s, TestEvents.at(T0 + sec * 1000L).alt(1_000 + sec * 50).enriched()));
        }
        rows.add(rules.onAlert(s, alert("rapid_descent", T0 + 300_000)));
        rows.add(rules.onGap(s, "010246"));
        return rows;
    }

    private static Alert alert(String type, long ts) {
        Alert a = new Alert();
        a.type = type;
        a.hex = "010246";
        a.eventTs = ts;
        return a;
    }
}
