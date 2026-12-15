package io.synadia.nats.connector.sources;

import io.nats.client.api.ObjectInfo;
import io.nats.client.api.ObjectStoreWatchOption;
import io.nats.client.api.ObjectStoreWatcher;
import io.nats.client.impl.NatsObjectStoreWatchSubscription;
import io.synadia.nats.connector.api.NatsOsWatchAttributes;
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
import java.util.ArrayList;
import java.util.List;

/**
 * Message source that watches a NATS Object Store bucket for changes.
 *
 * Fires for every PUT or DELETE operation on objects in the bucket.
 */
@Alias("os-watch-listener")
@DisplayName("Object Store Watch")
@MediaType(MediaType.APPLICATION_OCTET_STREAM)
public class NatsOsWatchSource extends Source<InputStream, NatsOsWatchAttributes> {

    private static final Logger log = LoggerFactory.getLogger(NatsOsWatchSource.class);

    @org.mule.runtime.extension.api.annotation.param.Connection
    private ConnectionProvider<NatsConnection> connectionProvider;

    @Parameter
    @DisplayName("Bucket")
    @Summary("Name of the Object Store bucket to watch")
    private String bucket;

    @Parameter
    @Optional(defaultValue = "false")
    @DisplayName("Include Deletes")
    @Summary("Include DELETE events (false = ignore deletes)")
    private boolean includeDeletes;

    @Parameter
    @Optional(defaultValue = "true")
    @DisplayName("Updates Only")
    @Summary("Only deliver updates (skip initial values). Set to false to receive all current objects on start.")
    private boolean updatesOnly;

    private NatsConnection connection;
    private NatsObjectStoreWatchSubscription watchSubscription;

    @Override
    public void onStart(SourceCallback<InputStream, NatsOsWatchAttributes> sourceCallback) {
        try {
            connection = connectionProvider.connect();
        } catch (Exception e) {
            throw new RuntimeException("Failed to connect to NATS for Object Store watch", e);
        }

        try {
            var os = connection.getConnection().objectStore(bucket);

            ObjectStoreWatchOption[] options = buildWatchOptions();

            watchSubscription = os.watch(new ObjectStoreWatcher() {
                @Override
                public void watch(ObjectInfo info) {
                    try {
                        if (!includeDeletes && info.isDeleted()) {
                            return;
                        }

                        NatsOsWatchAttributes attributes = new NatsOsWatchAttributes(
                                bucket,
                                info.getObjectName(),
                                info.getSize(),
                                info.getChunks(),
                                info.isDeleted(),
                                info.getModified() != null ? info.getModified().toString() : null
                        );

                        // Object Store watch only notifies of changes, not the data itself.
                        // We provide the object name and metadata; the flow can use os-get to fetch data if needed.
                        String eventInfo = String.format("{\"object\":\"%s\",\"size\":%d,\"deleted\":%s}",
                                info.getObjectName(), info.getSize(), info.isDeleted());

                        Result<InputStream, NatsOsWatchAttributes> result =
                                Result.<InputStream, NatsOsWatchAttributes>builder()
                                        .output(new ByteArrayInputStream(eventInfo.getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                                        .attributes(attributes)
                                        .build();

                        sourceCallback.handle(result);

                    } catch (Exception e) {
                        log.error("Error processing OS watch event for object '{}' in bucket '{}'",
                                info.getObjectName(), bucket, e);
                    }
                }

                @Override
                public void endOfData() {
                    log.debug("OS watch initial data complete for bucket '{}'", bucket);
                }
            }, options);

            log.info("OS watcher started — bucket: '{}', updatesOnly: {}, includeDeletes: {}",
                    bucket, updatesOnly, includeDeletes);

        } catch (Exception e) {
            throw new RuntimeException("Failed to start OS watch on bucket '" + bucket + "'", e);
        }
    }

    private ObjectStoreWatchOption[] buildWatchOptions() {
        List<ObjectStoreWatchOption> opts = new ArrayList<>();
        if (!includeDeletes) {
            opts.add(ObjectStoreWatchOption.IGNORE_DELETE);
        }
        if (updatesOnly) {
            opts.add(ObjectStoreWatchOption.UPDATES_ONLY);
        }
        return opts.toArray(new ObjectStoreWatchOption[0]);
    }

    @Override
    public void onStop() {
        if (watchSubscription != null) {
            try {
                watchSubscription.unsubscribe();
            } catch (Exception e) {
                log.warn("Error unsubscribing OS watch for bucket '{}'", bucket, e);
            }
            log.info("OS watcher stopped — bucket: '{}'", bucket);
        }

        if (connection != null) {
            connectionProvider.disconnect(connection);
        }
    }
}
