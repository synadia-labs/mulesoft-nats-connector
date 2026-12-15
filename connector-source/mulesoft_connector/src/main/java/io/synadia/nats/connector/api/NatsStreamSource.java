package io.synadia.nats.connector.api;

import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.Parameter;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;

/**
 * Configuration for a JetStream stream source or mirror.
 * Used to define cross-stream replication.
 */
public class NatsStreamSource {

    @Parameter
    @DisplayName("Source Stream Name")
    @Summary("Name of the stream to source/mirror from")
    private String sourceName;

    @Parameter
    @Optional(defaultValue = "0")
    @DisplayName("Start Sequence")
    @Summary("Sequence number to start sourcing from (0 for the beginning)")
    private long startSeq;

    @Parameter
    @Optional
    @DisplayName("Filter Subject")
    @Summary("Optional subject filter to apply when sourcing messages")
    private String filterSubject;

    @Parameter
    @Optional
    @DisplayName("Domain")
    @Summary("JetStream domain for cross-account or cross-cluster sourcing")
    private String domain;

    public String getSourceName() {
        return sourceName;
    }

    public long getStartSeq() {
        return startSeq;
    }

    public String getFilterSubject() {
        return filterSubject;
    }

    public String getDomain() {
        return domain;
    }
}
