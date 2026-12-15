package skyline.adsb.common.enrich;

/**
 * A country from Natural Earth admin-0.
 *
 * @param code ISO 3166-1 alpha-3 style code ({@code ADM0_A3}, always set, e.g. {@code EGY})
 * @param isoA2 ISO alpha-2 code ({@code ISO_A2_EH}), or null when Natural Earth has none
 * @param name short English name, e.g. {@code Egypt}
 */
public record Country(String code, String isoA2, String name) {}
