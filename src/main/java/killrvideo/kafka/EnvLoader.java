package killrvideo.kafka;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

/**
 * Loads key/value pairs from a {@code .env} file and makes them available to
 * the application via {@link #get(String)}.
 *
 * <p>Resolution order (highest priority first):
 * <ol>
 *   <li>Real OS environment variables ({@link System#getenv()})</li>
 *   <li>Values loaded from the {@code .env} file</li>
 * </ol>
 *
 * <p>The {@code .env} file is looked up relative to the working directory
 * ({@code user.dir}).  If the file does not exist the loader silently
 * continues with an empty map — no exception is thrown.
 *
 * <p>Syntax rules:
 * <ul>
 *   <li>Lines beginning with {@code #} are comments and are ignored.</li>
 *   <li>Blank lines are ignored.</li>
 *   <li>Each entry must be in the form {@code KEY=VALUE}.</li>
 *   <li>Surrounding whitespace on both key and value is stripped.</li>
 *   <li>An optional leading {@code export } keyword is stripped.</li>
 *   <li>Values may be optionally wrapped in single or double quotes,
 *       which are removed.</li>
 * </ul>
 */
public class EnvLoader {

    private static final Logger log = LoggerFactory.getLogger(EnvLoader.class);

    /** Populated once by {@link #load()}. */
    private static Map<String, String> dotEnvValues = Collections.emptyMap();

    private EnvLoader() {}

    /**
     * Reads {@code .env} from the current working directory and caches the
     * parsed values.  Safe to call multiple times; subsequent calls are no-ops.
     */
    public static void load() {
        load(Path.of(System.getProperty("user.dir"), ".env"));
    }

    /** Package-visible overload used by tests to supply an explicit path. */
    static void load(Path path) {
        if (!dotEnvValues.isEmpty()) {
            return; // already loaded
        }
        if (!Files.exists(path)) {
            log.debug(".env file not found at {} — skipping", path);
            return;
        }
        try {
            Map<String, String> parsed = new HashMap<>();
            for (String raw : Files.readAllLines(path)) {
                String line = raw.strip();
                if (line.isEmpty() || line.startsWith("#")) {
                    continue;
                }
                // Strip optional "export " prefix
                if (line.startsWith("export ")) {
                    line = line.substring(7).stripLeading();
                }
                int eq = line.indexOf('=');
                if (eq <= 0) {
                    continue; // not a KEY=VALUE line
                }
                String key   = line.substring(0, eq).strip();
                String value = line.substring(eq + 1).strip();
                // Strip surrounding quotes
                if (value.length() >= 2
                        && ((value.startsWith("\"") && value.endsWith("\""))
                        ||  (value.startsWith("'")  && value.endsWith("'")))) {
                    value = value.substring(1, value.length() - 1);
                }
                parsed.put(key, value);
            }
            dotEnvValues = Collections.unmodifiableMap(parsed);
            log.info("Loaded {} entries from {}", parsed.size(), path);
        } catch (IOException e) {
            log.warn("Could not read .env file at {}: {}", path, e.getMessage());
        }
    }

    /**
     * Returns the value for {@code name}, checking the real OS environment
     * first and falling back to the loaded {@code .env} values.
     *
     * @param name variable name
     * @return value, or {@code null} if not found in either source
     */
    public static String get(String name) {
        String osValue = System.getenv(name);
        if (osValue != null && !osValue.isBlank()) {
            return osValue;
        }
        return dotEnvValues.get(name);
    }

    /**
     * Convenience variant that returns {@code defaultValue} when the variable
     * is absent or blank in both sources.
     */
    public static String getOrDefault(String name, String defaultValue) {
        String value = get(name);
        return (value != null && !value.isBlank()) ? value : defaultValue;
    }
}
