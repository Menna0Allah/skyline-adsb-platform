package skyline.adsb.sinks.influx;

import java.io.Serializable;
import java.util.List;

/** Sends one batch of line-protocol points. Implementations need not be thread-safe. */
public interface InfluxWriteClient extends AutoCloseable {

    /** Writes the batch, or throws; a call is all-or-nothing from the caller's point of view. */
    void write(List<String> lines) throws InfluxWriteException;

    @Override
    void close();

    /** Creates the client on the TaskManager (the sink itself is serialized and shipped there). */
    @FunctionalInterface
    interface Factory extends Serializable {
        InfluxWriteClient create(InfluxSinkConfig config);
    }
}
