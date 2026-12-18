package skyline.adsb.realtime.output;

import static org.assertj.core.api.Assertions.assertThat;
import static skyline.adsb.realtime.TestEvents.T0;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.junit.jupiter.api.Test;
import skyline.adsb.realtime.TestEvents;
import skyline.adsb.realtime.functions.AirspaceAggregate;
import skyline.adsb.realtime.model.AirspaceStat;
import skyline.adsb.realtime.model.Alert;
import skyline.adsb.realtime.model.DlqMessage;
import skyline.adsb.realtime.model.IngestStat;
import skyline.adsb.realtime.model.Movement;
import skyline.adsb.realtime.rules.AlertRules;

/** InfluxDB points, alert JSON, Kafka records and the airspace aggregate. */
class OutputFormatsTest {

    private static Alert alert() {
        Alert a = new Alert();
        a.type = "squawk_7700";
        a.severity = "critical";
        a.hex = "017ff1";
        a.flight = "DEMO7700";
        a.lat = 28.5;
        a.lon = 31.1;
        a.altFt = 36_000;
        a.squawk = "7700";
        a.countryCode = "EGY";
        a.eventTs = T0;
        a.message = "squawk 7700 (general emergency)";
        a.alertId = AlertRules.alertId(a.type, a.hex, a.eventTs);
        return a;
    }

    @Test
    void airspacePoint() {
        AirspaceStat s = new AirspaceStat();
        s.country = "EGY";
        s.altBand = "gt_35k";
        s.windowEnd = T0;
        s.aircraftCount = 12;
        s.avgGsKt = 431.5;
        s.climbing = 1;
        s.descending = 2;
        s.military = 0;
        assertThat(InfluxPoints.airspace(s))
                .isEqualTo(
                        "airspace,alt_band=gt_35k,country=EGY aircraft_count=12i,avg_gs_kt=431.5,"
                                + "climbing=1i,descending=2i,military=0i 1797300000000");
    }

    @Test
    void positionPointUsesEventTime() {
        String line = InfluxPoints.position(TestEvents.at(T0).enriched());
        assertThat(line)
                .startsWith(
                        "aircraft_position,alt_band=gt_35k,hex=010246 lat=30,lon=31,alt_ft=36000i")
                .contains("callsign=\"MSR967\"")
                .contains("country=\"EGY\"")
                .endsWith(" " + T0);
    }

    @Test
    void movementAlertAndIngestionPoints() {
        assertThat(
                        InfluxPoints.movement(
                                new Movement("HECA", Movement.ARRIVAL, "010246", "MSR967", T0)))
                .isEqualTo(
                        "airport_movements,aircraft_hex=010246,airport_icao=HECA,direction=arrival"
                                + " count=1i,hex=\"010246\",callsign=\"MSR967\" "
                                + T0);
        assertThat(InfluxPoints.alert(alert()))
                .startsWith("alerts,hex=017ff1,severity=critical,type=squawk_7700 value=1i,")
                .contains("message=\"squawk 7700 (general emergency)\"");

        IngestStat i = new IngestStat();
        i.source = "replay";
        i.windowEnd = T0;
        i.eventsIn = 100;
        i.dlqCount = 2;
        assertThat(InfluxPoints.ingestion(i))
                .isEqualTo("ingestion,source=replay events_in=100i,dlq_count=2i " + T0);
    }

    @Test
    void simultaneousMovementsStayDistinctAndRetriesKeepTheSameIdentity() {
        Movement first = new Movement("HECA", Movement.ARRIVAL, "000001", "TEST1", T0);
        Movement second = new Movement("HECA", Movement.ARRIVAL, "000002", "TEST2", T0);
        String firstLine = InfluxPoints.movement(first);
        String secondLine = InfluxPoints.movement(second);
        // Influx identity is measurement + tags + timestamp; fields do not distinguish points.
        String firstKey = firstLine.substring(0, firstLine.indexOf(' ')) + " " + T0;
        String secondKey = secondLine.substring(0, secondLine.indexOf(' ')) + " " + T0;
        assertThat(firstKey).isNotEqualTo(secondKey);
        assertThat(InfluxPoints.movement(first)).isEqualTo(firstLine);
        assertThat(firstLine).contains("hex=\"000001\"");
    }

    @Test
    void alertJsonAndKafkaRecord() throws Exception {
        ProducerRecord<byte[], byte[]> r =
                new KafkaSinks.AlertSerializer("adsb.alerts").serialize(alert(), null, null);
        assertThat(r.topic()).isEqualTo("adsb.alerts");
        assertThat(new String(r.key(), StandardCharsets.UTF_8)).isEqualTo("017ff1");
        assertThat(r.timestamp()).isEqualTo(T0);

        JsonNode json = new ObjectMapper().readTree(r.value());
        assertThat(json.get("alert_version").asInt()).isEqualTo(1);
        assertThat(json.get("alert_id").asText()).hasSize(40);
        assertThat(json.get("type").asText()).isEqualTo("squawk_7700");
        assertThat(json.get("severity").asText()).isEqualTo("critical");
        assertThat(json.get("flight").asText()).isEqualTo("DEMO7700");
        assertThat(json.get("alt_ft").asInt()).isEqualTo(36_000);
        assertThat(json.get("country").asText()).isEqualTo("EGY");
        assertThat(json.get("event_ts").asLong()).isEqualTo(T0);
    }

    @Test
    void dlqRecordKeepsANullKey() {
        ProducerRecord<byte[], byte[]> r =
                new KafkaSinks.DlqSerializer("adsb.positions.dlq")
                        .serialize(new DlqMessage(null, "{\"x\":1}"), null, null);
        assertThat(r.key()).isNull();
        assertThat(new String(r.value(), StandardCharsets.UTF_8)).isEqualTo("{\"x\":1}");
    }

    @Test
    void airspaceAggregateCountsEachAircraftOnce() {
        AirspaceAggregate agg = new AirspaceAggregate();
        AirspaceAggregate.Acc a = agg.createAccumulator();
        agg.add(TestEvents.at(T0).hex("000001").gs(400.0).rate(1000).enriched(), a);
        agg.add(TestEvents.at(T0).hex("000002").gs(500.0).rate(-1000).military().enriched(), a);
        AirspaceAggregate.Acc b = agg.createAccumulator();
        agg.add(TestEvents.at(T0).hex("000003").gs(null).rate(0).enriched(), b);

        AirspaceStat s = agg.getResult(agg.merge(a, b));
        assertThat(s.country).isEqualTo("EGY");
        assertThat(s.altBand).isEqualTo("gt_35k");
        assertThat(s.aircraftCount).isEqualTo(3);
        assertThat(s.avgGsKt).isEqualTo(450.0); // the aircraft without speed is not averaged
        assertThat(s.climbing).isEqualTo(1);
        assertThat(s.descending).isEqualTo(1);
        assertThat(s.military).isEqualTo(1);
    }

    @Test
    void overWaterUsesTheWaterKey() {
        assertThat(AirspaceAggregate.countryKey(TestEvents.at(T0).overWater().enriched()))
                .isEqualTo(AirspaceStat.WATER);
    }
}
