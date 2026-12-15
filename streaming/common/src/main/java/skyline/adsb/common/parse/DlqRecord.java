package skyline.adsb.common.parse;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

/**
 * Builds the DLQ envelope for {@code adsb.positions.dlq} (DATA_CONTRACTS §3.7). The original record
 * is kept unchanged as a string in {@code raw}.
 */
public final class DlqRecord {

    public static final int VERSION = 1;

    /** {@code stage} value for Flink job 1. */
    public static final String STAGE_FLINK_REALTIME = "flink-realtime";

    /** {@code stage} value for Flink job 2. */
    public static final String STAGE_FLINK_ARCHIVE = "flink-archive";

    private static final ObjectMapper MAPPER = new ObjectMapper();

    private DlqRecord() {}

    /** JSON for one rejected record; {@code result} must be invalid. */
    public static String toJson(ParseResult result, String stage, long failedAtMs) {
        if (result.isValid()) {
            throw new IllegalArgumentException("A valid event does not go to the DLQ");
        }
        ObjectNode node = MAPPER.createObjectNode();
        node.put("dlq_version", VERSION);
        node.put("error_reason", result.reason().wire());
        node.put("error_detail", result.detail());
        node.put("stage", stage);
        node.put("failed_at", failedAtMs);
        node.put("hex", result.hex());
        node.put("raw", result.raw());
        try {
            return MAPPER.writeValueAsString(node);
        } catch (JsonProcessingException e) {
            throw new IllegalStateException("Cannot serialize a DLQ record", e);
        }
    }
}
