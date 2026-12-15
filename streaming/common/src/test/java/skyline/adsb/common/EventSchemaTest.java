package skyline.adsb.common;

import static org.assertj.core.api.Assertions.assertThat;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.InputStream;
import org.junit.jupiter.api.Test;

class EventSchemaTest {

    @Test
    void canonicalSchemaIsCopiedIntoTheJar() throws Exception {
        try (InputStream in = EventSchema.open()) {
            JsonNode schema = new ObjectMapper().readTree(in);

            assertThat(schema.path("title").asText()).isEqualTo("PositionEvent v1");
            assertThat(schema.path("properties").path("schema_version").path("const").asInt())
                    .isEqualTo(EventSchema.VERSION);
            assertThat(schema.path("additionalProperties").asBoolean(true)).isFalse();
        }
    }
}
