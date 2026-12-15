package io.synadia.nats.connector;

import io.synadia.nats.connector.connection.NatsConnectionProvider;
import io.synadia.nats.connector.operations.NatsJetStreamOperations;
import io.synadia.nats.connector.operations.NatsKeyValueOperations;
import io.synadia.nats.connector.operations.NatsObjectStoreOperations;
import io.synadia.nats.connector.operations.NatsPublishOperations;
import io.synadia.nats.connector.operations.NatsReplyOperations;
import io.synadia.nats.connector.sources.NatsJetStreamSubscribeSource;
import io.synadia.nats.connector.sources.NatsKvWatchSource;
import io.synadia.nats.connector.sources.NatsOsWatchSource;
import io.synadia.nats.connector.sources.NatsSubscribeSource;
import org.mule.runtime.extension.api.annotation.Configuration;
import org.mule.runtime.extension.api.annotation.Operations;
import org.mule.runtime.extension.api.annotation.Sources;
import org.mule.runtime.extension.api.annotation.connectivity.ConnectionProviders;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Placement;
import org.mule.runtime.extension.api.annotation.param.display.Summary;

/**
 * Global configuration for the NATS connector.
 */
@Configuration(name = "config")
@ConnectionProviders(NatsConnectionProvider.class)
@Operations({
        NatsPublishOperations.class,
        NatsReplyOperations.class,
        NatsJetStreamOperations.class,
        NatsKeyValueOperations.class,
        NatsObjectStoreOperations.class
})
@Sources({
        NatsSubscribeSource.class,
        NatsJetStreamSubscribeSource.class,
        NatsKvWatchSource.class,
        NatsOsWatchSource.class
})
public class NatsConfiguration {

    @Parameter
    @Optional(defaultValue = "30000")
    @DisplayName("Default Timeout (ms)")
    @Summary("Default timeout in milliseconds for request/reply and JetStream operations")
    @Placement(order = 1, tab = "Advanced")
    private long defaultTimeoutMs;

    public long getDefaultTimeoutMs() {
        return defaultTimeoutMs;
    }
}
