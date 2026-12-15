package skyline.adsb.sinks.influx;

import java.io.IOException;

/** A failed write. {@link #status()} is the HTTP status, or 0 for network errors and timeouts. */
public class InfluxWriteException extends IOException {

    private static final long serialVersionUID = 1L;

    private final int status;

    public InfluxWriteException(int status, String message, Throwable cause) {
        super("InfluxDB write failed (HTTP " + status + "): " + message, cause);
        this.status = status;
    }

    public int status() {
        return status;
    }

    /** Worth retrying: network error / timeout (0), 429 Too Many Requests, or any 5xx. */
    public boolean isRetryable() {
        return status == 0 || status == 429 || status >= 500;
    }

    /**
     * The data itself was rejected (400 bad line protocol / partial write, 413 too large, 422
     * outside the bucket's retention). Retrying cannot help, and failing the job would stop the
     * whole pipeline for a few bad points, so these points are dropped and counted.
     */
    public boolean isBadData() {
        return status == 400 || status == 413 || status == 422;
    }
}
