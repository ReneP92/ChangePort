import com.sun.net.httpserver.HttpServer;
import java.io.InputStream;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import org.apache.kafka.connect.data.Schema;
import org.apache.kafka.connect.data.SchemaBuilder;
import org.apache.kafka.connect.data.Struct;
import org.apache.kafka.connect.storage.Converter;

/**
 * Converts a message as Kafka Connect does, against a registry that leaves
 * requests unanswered, as one whose node is lost does. Run by
 * hack/connect-image-test.sh, with the converter's settings in a file.
 */
public class RegistryStallTest {
    private static final String CREATED = """
            {"artifact":{"groupId":"default","artifactId":"stall-value","artifactType":"AVRO"},
             "version":{"groupId":"default","artifactId":"stall-value","version":"1","artifactType":"AVRO",
                        "state":"ENABLED","globalId":7,"contentId":7}}""";

    public static void main(String[] args) throws Exception {
        Properties settings = new Properties();
        try (InputStream in = Files.newInputStream(Path.of(args[0]))) {
            settings.load(in);
        }
        answersTheSecondRequest(settings);
        neverAnswers(settings);
        System.exit(0);
    }

    private static void answersTheSecondRequest(Properties settings) throws Exception {
        List<String> bodies = new CopyOnWriteArrayList<>();
        long took = convert(settings, bodies, 1, Duration.ofSeconds(40));
        check(bodies.size() == 2, "the registry got " + bodies.size() + " requests, not 2");
        check(!bodies.get(0).isEmpty() && bodies.get(0).equals(bodies.get(1)),
                "the second request is not the first again: " + bodies);
        System.out.println("A lost answer is asked for again: converted after " + took + " s");
    }

    private static void neverAnswers(Properties settings) throws Exception {
        try {
            convert(settings, new CopyOnWriteArrayList<>(), Integer.MAX_VALUE, Duration.ofSeconds(100));
        } catch (ExecutionException e) {
            System.out.println("A registry that never answers fails the conversion: " + e.getCause());
            return;
        }
        check(false, "a registry that never answers does not fail the conversion");
    }

    /** Returns how many seconds converting took, with the first requests left unanswered. */
    private static long convert(Properties settings, List<String> bodies, int unanswered, Duration limit)
            throws Exception {
        HttpServer registry = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        registry.setExecutor(Executors.newCachedThreadPool());
        registry.createContext("/", exchange -> {
            byte[] body = exchange.getRequestBody().readAllBytes();
            bodies.add(new String(body, StandardCharsets.UTF_8));
            if (bodies.size() <= unanswered) {
                return;
            }
            byte[] answer = CREATED.getBytes(StandardCharsets.UTF_8);
            exchange.getResponseHeaders().add("Content-Type", "application/json");
            exchange.sendResponseHeaders(200, answer.length);
            try (var out = exchange.getResponseBody()) {
                out.write(answer);
            }
        });
        registry.start();
        Map<String, Object> configs = new HashMap<>();
        settings.forEach((name, value) -> configs.put((String) name, value));
        configs.put("apicurio.registry.url", "http://127.0.0.1:" + registry.getAddress().getPort() + "/apis/registry/v3");
        Converter converter = (Converter) Class.forName("io.apicurio.registry.utils.converter.AvroConverter")
                .getDeclaredConstructor().newInstance();
        converter.configure(configs, false);
        Schema schema = SchemaBuilder.struct().name("stall.Value").field("id", Schema.INT64_SCHEMA).build();
        Struct row = new Struct(schema).put("id", 1L);
        long started = System.nanoTime();
        try {
            byte[] message = Executors.newSingleThreadExecutor()
                    .submit(() -> converter.fromConnectData("stall", schema, row))
                    .get(limit.toSeconds(), TimeUnit.SECONDS);
            check(message != null && message.length > 0, "the message is empty");
        } catch (TimeoutException e) {
            check(false, "the conversion still hangs after " + limit.toSeconds() + " s");
        } finally {
            registry.stop(0);
        }
        return TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - started);
    }

    private static void check(boolean ok, String message) {
        if (!ok) {
            System.err.println(message);
            System.exit(1);
        }
    }
}
