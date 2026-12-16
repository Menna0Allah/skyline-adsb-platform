package skyline.adsb.common.config;

import java.util.HashMap;
import java.util.Map;

/**
 * Resolves a Flink job's settings, shared by both jobs. Each value comes from a program argument
 * ({@code --name value} or {@code --name=value}), else from an environment variable, else a
 * default. On YARN a job runs in a container without the client's environment, so the submit script
 * passes settings as arguments.
 */
public final class JobArgs {

    private JobArgs() {}

    /**
     * @param args program arguments
     * @param env the process environment
     * @param envNames setting name → environment variable name
     * @param defaults setting name → default value
     * @return setting name → value (a new, mutable map)
     */
    public static Map<String, String> resolve(
            String[] args,
            Map<String, String> env,
            Map<String, String> envNames,
            Map<String, String> defaults) {
        Map<String, String> v = new HashMap<>(defaults);
        envNames.forEach(
                (name, var) -> {
                    String value = env.get(var);
                    if (value != null && !value.isBlank()) {
                        v.put(name, value);
                    }
                });
        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (!a.startsWith("--")) {
                throw new IllegalArgumentException("Unexpected argument: " + a);
            }
            String name = a.substring(2);
            int eq = name.indexOf('=');
            if (eq >= 0) {
                v.put(name.substring(0, eq), name.substring(eq + 1));
            } else if (i + 1 < args.length) {
                v.put(name, args[++i]);
            } else {
                throw new IllegalArgumentException("Missing value for --" + name);
            }
        }
        return v;
    }
}
