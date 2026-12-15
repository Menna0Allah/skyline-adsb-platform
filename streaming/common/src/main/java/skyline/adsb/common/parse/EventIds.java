package skyline.adsb.common.parse;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;

/**
 * {@code event_id} = sha1 of {@code <hex>|<event_ts>|<lat %.6f>|<lon %.6f>} (DATA_CONTRACTS §3.2).
 *
 * <p>Must produce exactly the same string as the Python producers ({@code
 * ingestion/common/event.py}).
 */
public final class EventIds {

    private EventIds() {}

    /**
     * The canonical string that is hashed, e.g. {@code 010246|1797300023080|26.714676|50.440772}.
     */
    public static String canonical(String hex, long eventTs, double lat, double lon) {
        return String.format(Locale.ROOT, "%s|%d|%.6f|%.6f", hex, eventTs, lat, lon);
    }

    /** 40 lowercase hex characters. */
    public static String compute(String hex, long eventTs, double lat, double lon) {
        try {
            MessageDigest sha1 = MessageDigest.getInstance("SHA-1");
            byte[] digest =
                    sha1.digest(canonical(hex, eventTs, lat, lon).getBytes(StandardCharsets.UTF_8));
            return HexFormat.of().formatHex(digest);
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-1 is always available in the JDK", e);
        }
    }
}
