package skyline.adsb.sinks.influx;

import com.influxdb.client.InfluxDBClient;
import com.influxdb.client.InfluxDBClientFactory;
import com.influxdb.client.WriteApiBlocking;
import com.influxdb.client.domain.WritePrecision;
import com.influxdb.exceptions.InfluxException;
import java.util.List;

/** {@link InfluxWriteClient} over HTTP with {@code influxdb-client-java} (blocking write API). */
public final class HttpInfluxWriteClient implements InfluxWriteClient {

    private final InfluxDBClient client;
    private final WriteApiBlocking writeApi;
    private final String bucket;
    private final String org;

    public HttpInfluxWriteClient(InfluxSinkConfig config) {
        this.client =
                InfluxDBClientFactory.create(
                        config.url(), config.token().toCharArray(), config.org(), config.bucket());
        this.writeApi = client.getWriteApiBlocking();
        this.bucket = config.bucket();
        this.org = config.org();
    }

    @Override
    public void write(List<String> lines) throws InfluxWriteException {
        try {
            writeApi.writeRecords(bucket, org, WritePrecision.MS, lines);
        } catch (InfluxException e) {
            throw new InfluxWriteException(e.status(), String.valueOf(e.getMessage()), e);
        } catch (RuntimeException e) {
            // Anything else from the HTTP stack (I/O, timeouts) is treated as a network error.
            throw new InfluxWriteException(0, e.toString(), e);
        }
    }

    @Override
    public void close() {
        client.close();
    }
}
