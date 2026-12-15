package io.synadia.nats.connector.sources;

import io.nats.client.api.KeyValueEntry;
import io.nats.client.api.KeyValueOperation;
import io.nats.client.api.KeyValueWatcher;
import io.nats.client.api.KeyValueWatchOption;
import io.synadia.nats.connector.api.NatsKvWatchAttributes;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.api.connection.ConnectionProvider;
import org.mule.runtime.extension.api.annotation.Alias;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.mule.runtime.extension.api.runtime.operation.Result;
import org.mule.runtime.extension.api.runtime.source.Source;
import org.mule.runtime.extension.api.runtime.source.SourceCallback;
import org.mule.runtime.extension.api.annotation.param.MediaType;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.ByteArrayInputStream;
import java.io.InputStream;

/**
 * Message source that watches a NATS Key-Value bucket for changes.
 *
 * Fires for every PUT, DELETE, or PURGE operation on keys matching the filter.
 *
 * Usage in a Mule flow:
 * <pre>
 *   &lt;nats:kv-watch-listener config-ref="NATS_Config"
 *       bucket="my-bucket" keyFilter="&gt;"/&gt;
 * </pre>
 */
@Alias("kv-watch-listener")
@DisplayName("KV Watch")
@MediaType(MediaType.APPLICATION_OCTET_STREAM)
public class NatsKvWatchSource extends Source<InputStream, NatsKvWatchAttributes> {

    private static final Logger log = LoggerFactory.getLogger(NatsKvWatchSource.class);

    @org.mule.runtime.extension.api.annotation.param.Connection
    private ConnectionProvider<NatsConnection> connectionProvider;

    @Parameter
    @DisplayName("Bucket")
    @Summary("Name of the Key-Value bucket to watch")
    private String bucket;

    @Parameter
    @Optional(defaultValue = ">")
    @DisplayName("Key Filter")
    @Summary("Key filter pattern (supports wildcards: *, >). Default '>' watches all keys.")
    private String keyFilter;

    @Parameter
    @Optional(defaultValue = "false")
    @DisplayName("Include Deletes")
    @Summary("Include DELETE and PURGE events")
    private boolean includeDeletes;

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Updates Only")
    @Summary("Only deliver updates (skip initial values). Set to false to receive all current values on start.")
    private boolean updatesOnly;

    private NatsConnection connection;
    private io.nats.client.impl.NatsKeyValueWatchSubscription watchSubscription;

    @Override
    public void onStart(SourceCallback<InputStream, NatsKvWatchAttributes> sourceCallback) {
        try {
            connection = connectionProvider.connect();
        } catch (Exception e) {
            throw new RuntimeException("Failed to connect to NATS for KV watch", e);
        }

        try {
            var kv = connection.getConnection().keyValue(bucket);

            io.nats.client.api.KeyValueWatchOption[] options = buildWatchOptions();

            watchSubscription = kv.watch(keyFilter, new KeyValueWatcher() {
                @Override
                public void watch(KeyValueEntry entry) {
                    try {
                        if (!includeDeletes && entry.getOperation() != KeyValueOperation.PUT) {
                            return;
                        }

                        byte[] data = entry.getValue() != null ? entry.getValue() : new byte[0];

                        NatsKvWatchAttributes attributes = new NatsKvWatchAttributes(
                                bucket,
                                entry.getKey(),
                                entry.getOperation().name(),
                                entry.getRevision(),
                                entry.getCreated() != null ? entry.getCreated().toString() : null
                        );

                        Result<InputStream, NatsKvWatchAttributes> result =
                                Result.<InputStream, NatsKvWatchAttributes>builder()
                                        .output(new ByteArrayInputStream(data))
                                        .attributes(attributes)
                                        .build();

                        sourceCallback.handle(result);

                    } catch (Exception e) {
                        log.error("Error processing KV watch event for key '{}' in bucket '{}'",
                                entry.getKey(), bucket, e);
                    }
                }

                @Override
                public void endOfData() {
                    log.debug("KV watch initial data complete for bucket '{}'", bucket);
                }
            }, options);

            log.info("KV watcher started — bucket: '{}', filter: '{}', updatesOnly: {}, includeDeletes: {}",
                    bucket, keyFilter, updatesOnly, includeDeletes);

        } catch (Exception e) {
            throw new RuntimeException("Failed to start KV watch on bucket '" + bucket + "'", e);
        }
    }

    private io.nats.client.api.KeyValueWatchOption[] buildWatchOptions() {
        java.util.List<io.nats.client.api.KeyValueWatchOption> opts = new java.util.ArrayList<>();
        if (includeDeletes) {
            opts.add(io.nats.client.api.KeyValueWatchOption.INCLUDE_HISTORY);
        }
        if (updatesOnly) {
            opts.add(io.nats.client.api.KeyValueWatchOption.UPDATES_ONLY);
        }
        return opts.toArray(new io.nats.client.api.KeyValueWatchOption[0]);
    }

    @Override
    public void onStop() {
        if (watchSubscription != null) {
            try {
                watchSubscription.unsubscribe();
            } catch (Exception e) {
                log.warn("Error unsubscribing KV watch for bucket '{}'", bucket, e);
            }
            log.info("KV watcher stopped — bucket: '{}'", bucket);
        }

        if (connection != null) {
            connectionProvider.disconnect(connection);
        }
    }
}
