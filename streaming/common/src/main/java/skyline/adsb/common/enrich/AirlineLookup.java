package skyline.adsb.common.enrich;

import java.io.BufferedReader;
import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * Airline from a callsign. Airline flights use a 3-letter ICAO designator followed by the flight
 * number ({@code MSR967} → {@code MSR} → Egyptair). Registrations used as callsigns ({@code SUGFV})
 * have no airline.
 *
 * <p>Data: OpenFlights {@code airlines.dat} (no header; columns id, name, alias, IATA, ICAO,
 * callsign, country, active; {@code \N} = null). When several rows share an ICAO code, an active
 * one wins.
 */
public final class AirlineLookup {

    private static final Pattern AIRLINE_CALLSIGN = Pattern.compile("^([A-Z]{3})[0-9]");
    private static final Pattern ICAO = Pattern.compile("^[A-Z]{3}$");

    private static final int NAME = 1;
    private static final int ICAO_COL = 4;
    private static final int COUNTRY = 6;
    private static final int ACTIVE = 7;

    private final Map<String, Airline> byIcao;

    private AirlineLookup(Map<String, Airline> byIcao) {
        this.byIcao = byIcao;
    }

    public static AirlineLookup fromOpenFlightsDat(InputStream in) throws IOException {
        BufferedReader reader =
                new BufferedReader(new InputStreamReader(in, StandardCharsets.UTF_8));
        Map<String, Airline> byIcao = new HashMap<>();
        Map<String, Boolean> activeByIcao = new HashMap<>();
        String line;
        while ((line = reader.readLine()) != null) {
            List<String> f = Csv.split(line);
            if (f.size() <= ACTIVE) {
                continue;
            }
            String icao = value(f.get(ICAO_COL));
            String name = value(f.get(NAME));
            if (icao == null || name == null || !ICAO.matcher(icao).matches()) {
                continue;
            }
            boolean active = "Y".equalsIgnoreCase(value(f.get(ACTIVE)));
            Boolean seenActive = activeByIcao.get(icao);
            if (seenActive == null || (!seenActive && active)) {
                byIcao.put(icao, new Airline(icao, name, value(f.get(COUNTRY))));
                activeByIcao.put(icao, active);
            }
        }
        if (byIcao.isEmpty()) {
            throw new IOException("No airlines with an ICAO code in airlines.dat");
        }
        return new AirlineLookup(byIcao);
    }

    /** Number of distinct ICAO codes loaded. */
    public int size() {
        return byIcao.size();
    }

    /** The 3-letter ICAO prefix of an airline callsign, or {@code null}. */
    public static String icaoPrefix(String callsign) {
        if (callsign == null) {
            return null;
        }
        Matcher m = AIRLINE_CALLSIGN.matcher(callsign.trim().toUpperCase(java.util.Locale.ROOT));
        return m.find() ? m.group(1) : null;
    }

    /** The airline for an ICAO code, or {@code null} when it is not in the data. */
    public Airline byIcao(String icao) {
        return icao == null ? null : byIcao.get(icao);
    }

    /** The airline flying a callsign, or {@code null}. */
    public Airline forCallsign(String callsign) {
        return byIcao(icaoPrefix(callsign));
    }

    private static String value(String s) {
        if (s == null) {
            return null;
        }
        String v = s.trim();
        return v.isEmpty() || v.equals("\\N") || v.equalsIgnoreCase("N/A") || v.equals("-")
                ? null
                : v;
    }
}
