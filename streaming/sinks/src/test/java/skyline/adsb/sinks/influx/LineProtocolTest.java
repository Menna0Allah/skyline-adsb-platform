package skyline.adsb.sinks.influx;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import org.junit.jupiter.api.Test;

class LineProtocolTest {

    @Test
    void airspacePoint() {
        String line =
                LineProtocol.measurement("airspace")
                        .tag("country", "EGY")
                        .tag("alt_band", "gt_35k")
                        .field("aircraft_count", 12L)
                        .field("avg_gs_kt", 431.5)
                        .timestampMs(1797300000000L)
                        .build();
        // tags sorted by key
        assertThat(line)
                .isEqualTo(
                        "airspace,alt_band=gt_35k,country=EGY aircraft_count=12i,avg_gs_kt=431.5"
                                + " 1797300000000");
    }

    @Test
    void fieldTypes() {
        String line =
                LineProtocol.measurement("m")
                        .field("i", 7)
                        .field("f", 1.0e10)
                        .field("small", 0.000001)
                        .field("b", true)
                        .field("s", "MSR967")
                        .build();
        assertThat(line).isEqualTo("m i=7i,f=10000000000,small=0.000001,b=true,s=\"MSR967\"");
    }

    @Test
    void nullsAndEmptiesAreLeftOut() {
        String line =
                LineProtocol.measurement("m")
                        .tag("country", null)
                        .tag("airport", "")
                        .field("a", (Long) null)
                        .field("b", (Double) null)
                        .field("nan", Double.NaN)
                        .field("inf", Double.POSITIVE_INFINITY)
                        .field("s", (String) null)
                        .field("ok", 1L)
                        .build();
        assertThat(line).isEqualTo("m ok=1i");
    }

    @Test
    void escaping() {
        String line =
                LineProtocol.measurement("my measurement,x")
                        .tag("tag key", "a=b,c d")
                        .field("field,key", "say \"hi\" \\o/")
                        .build();
        assertThat(line)
                .isEqualTo(
                        "my\\ measurement\\,x,tag\\ key=a\\=b\\,c\\ d"
                                + " field\\,key=\"say \\\"hi\\\" \\\\o/\"");
    }

    @Test
    void needsAField() {
        LineProtocol p = LineProtocol.measurement("m").tag("a", "b");
        assertThat(p.hasFields()).isFalse();
        assertThatThrownBy(p::build).isInstanceOf(IllegalStateException.class);
        assertThatThrownBy(() -> LineProtocol.measurement(""))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
