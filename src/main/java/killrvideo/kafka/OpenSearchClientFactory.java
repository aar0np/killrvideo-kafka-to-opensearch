package killrvideo.kafka;

import org.apache.hc.client5.http.auth.AuthScope;
import org.apache.hc.client5.http.auth.UsernamePasswordCredentials;
import org.apache.hc.client5.http.impl.auth.BasicCredentialsProvider;
import org.apache.hc.client5.http.impl.nio.PoolingAsyncClientConnectionManagerBuilder;
import org.apache.hc.client5.http.ssl.ClientTlsStrategyBuilder;
import org.apache.hc.client5.http.ssl.NoopHostnameVerifier;
import org.apache.hc.core5.http.HttpHost;
import org.apache.hc.core5.ssl.SSLContextBuilder;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import com.fasterxml.jackson.datatype.jsr310.JavaTimeModule;
import org.opensearch.client.json.jackson.JacksonJsonpMapper;
import org.opensearch.client.opensearch.OpenSearchClient;
import org.opensearch.client.transport.OpenSearchTransport;
import org.opensearch.client.transport.httpclient5.ApacheHttpClient5TransportBuilder;

/**
 * Builds and returns a configured {@link OpenSearchClient}.
 *
 * <p>Connection parameters are read from environment variables:
 * <ul>
 *   <li>{@code OPENSEARCH_HOST} – hostname or IP of the OpenSearch node</li>
 *   <li>{@code OPENSEARCH_PORT} – port (default: 9200)</li>
 *   <li>{@code OPENSEARCH_USERNAME} – basic-auth username</li>
 *   <li>{@code OPENSEARCH_PASSWORD} – basic-auth password</li>
 * </ul>
 *
 * <p>TLS hostname verification is disabled so the client works with
 * self-signed certificates used in local / dev clusters.
 */
public class OpenSearchClientFactory {

    private OpenSearchClientFactory() {}

    public static OpenSearchClient create() throws Exception {

        String host     = requireEnv("OPENSEARCH_HOST");
        String username = requireEnv("OPENSEARCH_USERNAME");
        String password = requireEnv("OPENSEARCH_PASSWORD");
        int    port     = EnvLoader.get("OPENSEARCH_PORT") != null
                ? Integer.parseInt(EnvLoader.get("OPENSEARCH_PORT"))
                : 9200;

        final HttpHost httpHost = new HttpHost("http", host, port);

        final BasicCredentialsProvider credentialsProvider = new BasicCredentialsProvider();
        credentialsProvider.setCredentials(
                new AuthScope(httpHost),
                new UsernamePasswordCredentials(username, password.toCharArray())
        );

        // Trust all certificates — acceptable for dev/local clusters with self-signed certs.
        final var sslContext = SSLContextBuilder.create()
                .loadTrustMaterial(null, (chains, authType) -> true)
                .build();

        final OpenSearchTransport transport = ApacheHttpClient5TransportBuilder
                .builder(httpHost)
                .setMapper(new JacksonJsonpMapper(
                        new ObjectMapper()
                                .registerModule(new JavaTimeModule())
                                .configure(SerializationFeature.WRITE_DATES_AS_TIMESTAMPS, false)))
                .setHttpClientConfigCallback(httpClientBuilder -> {
                    final var tlsStrategy = ClientTlsStrategyBuilder.create()
                            .setSslContext(sslContext)
                            .setHostnameVerifier(NoopHostnameVerifier.INSTANCE)
                            .build();
                    final var connectionManager = PoolingAsyncClientConnectionManagerBuilder.create()
                            .setTlsStrategy(tlsStrategy)
                            .build();
                    return httpClientBuilder
                            .setDefaultCredentialsProvider(credentialsProvider)
                            .setConnectionManager(connectionManager);
                })
                .build();

        return new OpenSearchClient(transport);
    }

    private static String requireEnv(String name) {
        String value = EnvLoader.get(name);
        if (value == null || value.isBlank()) {
            throw new IllegalStateException("Required environment variable not set: " + name);
        }
        return value;
    }
}
