package io.changeport.connect;

import com.microsoft.kiota.ApiException;
import io.apicurio.registry.client.RegistryClientFactory;
import io.apicurio.registry.client.common.RegistryClientOptions;
import io.apicurio.registry.resolver.DefaultSchemaResolver;
import io.apicurio.registry.resolver.SchemaParser;
import io.apicurio.registry.resolver.client.RegistryClientFacade;
import io.apicurio.registry.resolver.client.RegistryClientFacadeImpl;
import io.apicurio.registry.resolver.config.SchemaResolverConfig;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Map;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * Apicurio's schema resolver, with time limits on its requests to the schema
 * registry. Apicurio's converter sets none and has no setting for them
 * (https://github.com/Apicurio/apicurio-registry/issues/10822), so one lost
 * answer would stop a source for good while Kafka Connect says that it runs.
 *
 * <p>The connectors name it as their converters'
 * {@code apicurio.registry.schema-resolver}. It reaches the registry without
 * authentication or TLS, as the Connect worker does inside the cluster.
 */
public class TimedSchemaResolver<S, T> extends DefaultSchemaResolver<S, T> {
    private static final Logger LOG = LoggerFactory.getLogger(TimedSchemaResolver.class);

    private static final Duration CONNECT_LIMIT = Duration.ofSeconds(5);
    private static final Duration ANSWER_LIMIT = Duration.ofSeconds(10);
    private static final Duration PAUSE = Duration.ofSeconds(1);

    /**
     * For how long a request is made again. The task fails after it, and is
     * restarted; longer would not help, as Kafka ends the transaction that
     * the task may have open after a minute.
     */
    private static final Duration RETRY_LIMIT = Duration.ofSeconds(45);

    @Override
    public void configure(Map<String, ?> configs, SchemaParser<S, T> schemaParser) {
        if (getClientFacade() == null) {
            setClientFacade(retrying(client(new SchemaResolverConfig(configs).getRegistryUrl())));
        }
        super.configure(configs, schemaParser);
    }

    /**
     * The client's own retries are off: they send a request's body only once
     * (https://github.com/Apicurio/apicurio-registry/issues/10690).
     */
    private static RegistryClientFacade client(String url) {
        return new RegistryClientFacadeImpl(RegistryClientFactory.create(RegistryClientOptions.create(url)
                .requestTimeout(CONNECT_LIMIT.toMillis(), ANSWER_LIMIT.toMillis())
                .disableRetry()));
    }

    private static RegistryClientFacade retrying(RegistryClientFacade client) {
        return (RegistryClientFacade) Proxy.newProxyInstance(TimedSchemaResolver.class.getClassLoader(),
                new Class<?>[] {RegistryClientFacade.class},
                (proxy, method, arguments) -> call(client, method, arguments));
    }

    private static Object call(RegistryClientFacade client, Method method, Object[] arguments) throws Throwable {
        long started = System.nanoTime();
        while (true) {
            try {
                return method.invoke(client, arguments);
            } catch (InvocationTargetException e) {
                Throwable failure = e.getCause();
                if (causedBy(failure, InterruptedException.class) != null) {
                    // The client has cleared the thread's flag.
                    Thread.currentThread().interrupt();
                    throw failure;
                }
                if (answered(failure) || System.nanoTime() - started > RETRY_LIMIT.toNanos()) {
                    throw failure;
                }
                LOG.warn("The schema registry did not answer {}, which is asked again: {}", method.getName(),
                        failure.toString());
                try {
                    Thread.sleep(PAUSE.toMillis());
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    throw failure;
                }
            }
        }
    }

    /** Whether the registry itself refused the request, which asking again would not change. */
    private static boolean answered(Throwable failure) {
        ApiException refusal = causedBy(failure, ApiException.class);
        return refusal != null && refusal.getResponseStatusCode() >= 400 && refusal.getResponseStatusCode() < 500;
    }

    private static <T extends Throwable> T causedBy(Throwable failure, Class<T> type) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (type.isInstance(cause)) {
                return type.cast(cause);
            }
        }
        return null;
    }
}
