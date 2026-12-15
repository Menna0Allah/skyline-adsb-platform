package skyline.adsb.common.parse;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.junit.jupiter.api.Test;
import skyline.adsb.common.model.PositionEvent;

class DlqRecordTest {

    @Test
    void wrapsTheRawRecordUnchanged() throws Exception {
        String raw = "{\"hex\":\"3c6709\",\"gs_kt\":807.9, \"x\": \"ü\"}";
        ParseResult r =
                ParseResult.error(ErrorReason.SCHEMA_VIOLATION, "gs_kt: too fast", "3c6709", raw);

        JsonNode dlq =
                new ObjectMapper()
                        .readTree(
                                DlqRecord.toJson(
                                        r, DlqRecord.STAGE_FLINK_REALTIME, 1797300000123L));

        assertThat(dlq.get("dlq_version").asInt()).isEqualTo(1);
        assertThat(dlq.get("error_reason").asText()).isEqualTo("schema_violation");
        assertThat(dlq.get("error_detail").asText()).isEqualTo("gs_kt: too fast");
        assertThat(dlq.get("stage").asText()).isEqualTo("flink-realtime");
        assertThat(dlq.get("failed_at").asLong()).isEqualTo(1797300000123L);
        assertThat(dlq.get("hex").asText()).isEqualTo("3c6709");
        assertThat(dlq.get("raw").asText()).isEqualTo(raw);
    }

    @Test
    void hexIsNullWhenUnknown() throws Exception {
        ParseResult r = ParseResult.error(ErrorReason.PARSE_ERROR, "bad", null, "garbage");
        JsonNode dlq = new ObjectMapper().readTree(DlqRecord.toJson(r, "flink-archive", 1L));
        assertThat(dlq.get("hex").isNull()).isTrue();
    }

    @Test
    void refusesValidEvents() {
        PositionEvent e = new PositionEvent();
        e.hex = "abcdef";
        assertThatThrownBy(() -> DlqRecord.toJson(ParseResult.ok(e), "flink-realtime", 1L))
                .isInstanceOf(IllegalArgumentException.class);
    }
}
