package io.synadia.nats.connector.operations;

import io.nats.client.JetStream;
import io.nats.client.JetStreamManagement;
import io.nats.client.api.CompressionOption;
import io.nats.client.api.DiscardPolicy;
import io.nats.client.api.External;
import io.nats.client.api.MessageGetRequest;
import io.nats.client.api.MessageInfo;
import io.nats.client.api.Mirror;
import io.nats.client.api.PublishAck;
import io.nats.client.api.RetentionPolicy;
import io.nats.client.api.Source;
import io.nats.client.api.StorageType;
import io.nats.client.api.StreamConfiguration;
import io.nats.client.api.StreamInfo;
import io.nats.client.impl.NatsMessage;
import io.synadia.nats.connector.api.NatsCompressionOption;
import io.synadia.nats.connector.api.NatsDiscardPolicy;
import io.synadia.nats.connector.api.NatsReplicas;
import io.synadia.nats.connector.api.NatsRetentionPolicy;
import io.synadia.nats.connector.api.NatsStorageType;
import io.synadia.nats.connector.api.NatsStreamSource;
import io.synadia.nats.connector.connection.NatsConnection;
import org.mule.runtime.extension.api.annotation.Alias;
import org.mule.runtime.extension.api.annotation.param.Connection;
import org.mule.runtime.extension.api.annotation.param.Content;
import org.mule.runtime.extension.api.annotation.param.Optional;
import org.mule.runtime.extension.api.annotation.param.display.DisplayName;
import org.mule.runtime.extension.api.annotation.param.display.Summary;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.InputStream;
import java.time.Duration;

/**
 * JetStream operations: publish to streams.
 */
public class NatsJetStreamOperations {

    private static final Logger log = LoggerFactory.getLogger(NatsJetStreamOperations.class);

    /**
     * Publishes a message to a JetStream subject.
     * Returns a summary string with stream name, sequence, and duplicate flag.
     */
    @DisplayName("JetStream Publish")
    @Alias("js-publish")
    @org.mule.runtime.extension.api.annotation.param.MediaType("text/plain")
    public String jetStreamPublish(
            @Connection NatsConnection connection,
            @DisplayName("Subject") String subject,
            @Content @DisplayName("Payload") InputStream payload,
            @Optional @DisplayName("Headers") java.util.Map<String, String> headers,
            @Optional @DisplayName("Message ID")
            @Summary("Optional deduplication message ID") String messageId) throws Exception {

        JetStream js = connection.jetStream();

        byte[] data = payload != null ? payload.readAllBytes() : new byte[0];

        io.nats.client.impl.Headers natsHeaders = headers != null && !headers.isEmpty()
                ? NatsPublishOperations.toNatsHeaders(headers)
                : new io.nats.client.impl.Headers();

        if (messageId != null && !messageId.isBlank()) {
            natsHeaders.add("Nats-Msg-Id", messageId);
        }

        NatsMessage.Builder builder = NatsMessage.builder()
                .subject(subject)
                .data(data);

        if (!natsHeaders.isEmpty()) {
            builder.headers(natsHeaders);
        }

        PublishAck ack = js.publish(builder.build());

        log.debug("JetStream publish to '{}' — stream: {}, seq: {}", subject, ack.getStream(), ack.getSeqno());
        return String.format("stream=%s, sequence=%d, duplicate=%s",
                ack.getStream(), ack.getSeqno(), ack.isDuplicate());
    }

    /**
     * Creates or updates a JetStream stream.
     * Returns a summary string with the stream name and subject(s).
     */
    @DisplayName("JetStream Create Stream")
    @Alias("js-create-stream")
    @org.mule.runtime.extension.api.annotation.param.MediaType("text/plain")
    public String jetStreamCreateStream(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName,
            @DisplayName("Subjects") @Summary("Comma-separated list of subjects (e.g. orders.>)") String subjects,
            @Optional @DisplayName("Description")
            @Summary("Optional stream description") String description,
            @Optional(defaultValue = "File") @DisplayName("Storage Type")
            @Summary("Storage type: File or Memory") NatsStorageType storageType,
            @Optional(defaultValue = "Limits") @DisplayName("Retention Policy")
            @Summary("Retention policy: Limits, Interest, or WorkQueue") NatsRetentionPolicy retentionPolicy,
            @Optional(defaultValue = "Old") @DisplayName("Discard Policy")
            @Summary("Discard policy when stream is full: Old or New") NatsDiscardPolicy discardPolicy,
            @Optional(defaultValue = "None") @DisplayName("Compression")
            @Summary("Compression option: None or S2") NatsCompressionOption compression,
            @Optional(defaultValue = "ONE") @DisplayName("Replicas")
            @Summary("Number of replicas") NatsReplicas replicas,
            @Optional(defaultValue = "-1") @DisplayName("Max Messages")
            @Summary("Maximum number of messages (-1 for unlimited)") long maxMessages,
            @Optional(defaultValue = "-1") @DisplayName("Max Messages Per Subject")
            @Summary("Maximum messages per subject (-1 for unlimited)") long maxMessagesPerSubject,
            @Optional(defaultValue = "-1") @DisplayName("Max Bytes")
            @Summary("Maximum total size in bytes (-1 for unlimited)") long maxBytes,
            @Optional(defaultValue = "-1") @DisplayName("Max Message Size")
            @Summary("Maximum individual message size in bytes (-1 for unlimited)") long maxMsgSize,
            @Optional(defaultValue = "-1") @DisplayName("Max Age (seconds)")
            @Summary("Maximum message age in seconds (-1 for unlimited)") long maxAgeSeconds,
            @Optional(defaultValue = "-1") @DisplayName("Max Consumers")
            @Summary("Maximum number of consumers (-1 for unlimited)") long maxConsumers,
            @Optional(defaultValue = "0") @DisplayName("Duplicate Window (seconds)")
            @Summary("Deduplication window in seconds (0 for server default)") long duplicateWindowSeconds,
            @Optional(defaultValue = "0") @DisplayName("First Sequence")
            @Summary("Initial sequence number (0 for server default)") long firstSequence,
            @Optional(defaultValue = "false") @DisplayName("No Ack")
            @Summary("Disable message acknowledgement") boolean noAck,
            @Optional(defaultValue = "false") @DisplayName("Allow Rollup")
            @Summary("Allow stream purge via rollup") boolean allowRollup,
            @Optional(defaultValue = "false") @DisplayName("Allow Direct")
            @Summary("Allow direct get of messages") boolean allowDirect,
            @Optional(defaultValue = "false") @DisplayName("Mirror Direct")
            @Summary("Allow direct get from mirrors") boolean mirrorDirect,
            @Optional(defaultValue = "false") @DisplayName("Deny Delete")
            @Summary("Deny message deletion") boolean denyDelete,
            @Optional(defaultValue = "false") @DisplayName("Deny Purge")
            @Summary("Deny stream purge") boolean denyPurge,
            @Optional(defaultValue = "false") @DisplayName("Discard New Per Subject")
            @Summary("Apply discard-new policy per subject") boolean discardNewPerSubject,
            @Optional(defaultValue = "false") @DisplayName("Allow Message TTL")
            @Summary("Allow per-message TTL") boolean allowMessageTtl,
            @Optional @DisplayName("Metadata")
            @Summary("Optional key-value metadata for the stream") java.util.Map<String, String> metadata,
            @Optional @DisplayName("Mirror")
            @Summary("Mirror configuration — this stream will be a read-only mirror of the specified stream") NatsStreamSource mirror,
            @Optional @DisplayName("Sources")
            @Summary("List of source streams to aggregate into this stream") java.util.List<NatsStreamSource> sources) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();

        String[] subjectArray = subjects.split("\\s*,\\s*");

        StreamConfiguration.Builder builder = StreamConfiguration.builder()
                .name(streamName)
                .subjects(subjectArray)
                .storageType(StorageType.valueOf(storageType.name()))
                .retentionPolicy(RetentionPolicy.valueOf(retentionPolicy.name()))
                .discardPolicy(DiscardPolicy.valueOf(discardPolicy.name()))
                .compressionOption(CompressionOption.valueOf(compression.name()))
                .replicas(replicas.toInt())
                .noAck(noAck)
                .allowRollup(allowRollup)
                .allowDirect(allowDirect)
                .mirrorDirect(mirrorDirect)
                .denyDelete(denyDelete)
                .denyPurge(denyPurge)
                .discardNewPerSubject(discardNewPerSubject)
                .allowMessageTtl(allowMessageTtl);

        if (description != null && !description.isBlank()) {
            builder.description(description);
        }
        if (maxMessages > 0) {
            builder.maxMessages(maxMessages);
        }
        if (maxMessagesPerSubject > 0) {
            builder.maxMessagesPerSubject(maxMessagesPerSubject);
        }
        if (maxBytes > 0) {
            builder.maxBytes(maxBytes);
        }
        if (maxMsgSize > 0) {
            builder.maxMsgSize(maxMsgSize);
        }
        if (maxAgeSeconds > 0) {
            builder.maxAge(Duration.ofSeconds(maxAgeSeconds));
        }
        if (maxConsumers > 0) {
            builder.maxConsumers(maxConsumers);
        }
        if (duplicateWindowSeconds > 0) {
            builder.duplicateWindow(Duration.ofSeconds(duplicateWindowSeconds));
        }
        if (firstSequence > 0) {
            builder.firstSequence(firstSequence);
        }
        if (metadata != null && !metadata.isEmpty()) {
            builder.metadata(metadata);
        }
        if (mirror != null) {
            builder.mirror(buildMirror(mirror));
        }
        if (sources != null && !sources.isEmpty()) {
            builder.sources(sources.stream().map(this::buildSource).toList());
        }

        StreamInfo info = jsm.addStream(builder.build());

        log.info("JetStream stream created/updated: '{}' with subjects {}", streamName, subjects);
        return String.format("stream=%s, subjects=[%s], storage=%s, retention=%s, replicas=%d",
                info.getConfiguration().getName(),
                String.join(", ", info.getConfiguration().getSubjects()),
                info.getConfiguration().getStorageType(),
                info.getConfiguration().getRetentionPolicy(),
                info.getConfiguration().getReplicas());
    }

    private Mirror buildMirror(NatsStreamSource src) {
        Mirror.Builder b = Mirror.builder().sourceName(src.getSourceName());
        if (src.getStartSeq() > 0) b.startSeq(src.getStartSeq());
        if (src.getFilterSubject() != null && !src.getFilterSubject().isBlank()) b.filterSubject(src.getFilterSubject());
        if (src.getDomain() != null && !src.getDomain().isBlank()) b.domain(src.getDomain());
        return b.build();
    }

    private Source buildSource(NatsStreamSource src) {
        Source.Builder b = Source.builder().sourceName(src.getSourceName());
        if (src.getStartSeq() > 0) b.startSeq(src.getStartSeq());
        if (src.getFilterSubject() != null && !src.getFilterSubject().isBlank()) b.filterSubject(src.getFilterSubject());
        if (src.getDomain() != null && !src.getDomain().isBlank()) b.domain(src.getDomain());
        return b.build();
    }

    /**
     * Updates an existing JetStream stream configuration.
     * Returns a summary string with the updated stream configuration.
     */
    @DisplayName("JetStream Update Stream")
    @Alias("js-update-stream")
    @org.mule.runtime.extension.api.annotation.param.MediaType("text/plain")
    public String jetStreamUpdateStream(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName,
            @Optional @DisplayName("Subjects") @Summary("Comma-separated list of subjects (e.g. orders.>)") String subjects,
            @Optional @DisplayName("Description")
            @Summary("Optional stream description") String description,
            @Optional @DisplayName("Storage Type")
            @Summary("Storage type: File or Memory") NatsStorageType storageType,
            @Optional @DisplayName("Retention Policy")
            @Summary("Retention policy: Limits, Interest, or WorkQueue") NatsRetentionPolicy retentionPolicy,
            @Optional @DisplayName("Discard Policy")
            @Summary("Discard policy when stream is full: Old or New") NatsDiscardPolicy discardPolicy,
            @Optional @DisplayName("Compression")
            @Summary("Compression option: None or S2") NatsCompressionOption compression,
            @Optional @DisplayName("Replicas")
            @Summary("Number of replicas") NatsReplicas replicas,
            @Optional @DisplayName("Max Messages")
            @Summary("Maximum number of messages (-1 for unlimited)") Long maxMessages,
            @Optional @DisplayName("Max Messages Per Subject")
            @Summary("Maximum messages per subject (-1 for unlimited)") Long maxMessagesPerSubject,
            @Optional @DisplayName("Max Bytes")
            @Summary("Maximum total size in bytes (-1 for unlimited)") Long maxBytes,
            @Optional @DisplayName("Max Message Size")
            @Summary("Maximum individual message size in bytes (-1 for unlimited)") Long maxMsgSize,
            @Optional @DisplayName("Max Age (seconds)")
            @Summary("Maximum message age in seconds (-1 for unlimited)") Long maxAgeSeconds,
            @Optional @DisplayName("Max Consumers")
            @Summary("Maximum number of consumers (-1 for unlimited)") Long maxConsumers,
            @Optional @DisplayName("Duplicate Window (seconds)")
            @Summary("Deduplication window in seconds") Long duplicateWindowSeconds,
            @Optional @DisplayName("Metadata")
            @Summary("Optional key-value metadata for the stream") java.util.Map<String, String> metadata,
            @Optional @DisplayName("Sources")
            @Summary("List of source streams to aggregate into this stream") java.util.List<NatsStreamSource> sources) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();

        // Fetch current config as the base
        StreamConfiguration current = jsm.getStreamInfo(streamName).getConfiguration();
        StreamConfiguration.Builder builder = StreamConfiguration.builder(current);

        if (subjects != null && !subjects.isBlank()) {
            builder.subjects(subjects.split("\\s*,\\s*"));
        }
        if (description != null) {
            builder.description(description);
        }
        if (storageType != null) {
            builder.storageType(StorageType.valueOf(storageType.name()));
        }
        if (retentionPolicy != null) {
            builder.retentionPolicy(RetentionPolicy.valueOf(retentionPolicy.name()));
        }
        if (discardPolicy != null) {
            builder.discardPolicy(DiscardPolicy.valueOf(discardPolicy.name()));
        }
        if (compression != null) {
            builder.compressionOption(CompressionOption.valueOf(compression.name()));
        }
        if (replicas != null) {
            builder.replicas(replicas.toInt());
        }
        if (maxMessages != null && maxMessages > 0) {
            builder.maxMessages(maxMessages);
        }
        if (maxMessagesPerSubject != null && maxMessagesPerSubject > 0) {
            builder.maxMessagesPerSubject(maxMessagesPerSubject);
        }
        if (maxBytes != null && maxBytes > 0) {
            builder.maxBytes(maxBytes);
        }
        if (maxMsgSize != null && maxMsgSize > 0) {
            builder.maxMsgSize(maxMsgSize);
        }
        if (maxAgeSeconds != null && maxAgeSeconds > 0) {
            builder.maxAge(Duration.ofSeconds(maxAgeSeconds));
        }
        if (maxConsumers != null && maxConsumers > 0) {
            builder.maxConsumers(maxConsumers);
        }
        if (duplicateWindowSeconds != null && duplicateWindowSeconds > 0) {
            builder.duplicateWindow(Duration.ofSeconds(duplicateWindowSeconds));
        }
        if (metadata != null && !metadata.isEmpty()) {
            builder.metadata(metadata);
        }
        if (sources != null && !sources.isEmpty()) {
            builder.sources(sources.stream().map(this::buildSource).toList());
        }

        StreamInfo info = jsm.updateStream(builder.build());

        log.info("JetStream stream updated: '{}'", streamName);
        return String.format("stream=%s, subjects=[%s], storage=%s, retention=%s, replicas=%d",
                info.getConfiguration().getName(),
                String.join(", ", info.getConfiguration().getSubjects()),
                info.getConfiguration().getStorageType(),
                info.getConfiguration().getRetentionPolicy(),
                info.getConfiguration().getReplicas());
    }

    /**
     * Deletes a JetStream stream.
     * Returns true if the stream was successfully deleted.
     */
    @DisplayName("JetStream Delete Stream")
    @Alias("js-delete-stream")
    @org.mule.runtime.extension.api.annotation.param.MediaType("text/plain")
    public String jetStreamDeleteStream(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();
        boolean deleted = jsm.deleteStream(streamName);

        log.info("JetStream stream '{}' deleted: {}", streamName, deleted);
        return String.format("stream=%s, deleted=%s", streamName, deleted);
    }

    /**
     * Lists all JetStream stream names.
     */
    @DisplayName("JetStream List Streams")
    @Alias("js-list-streams")
    public java.util.List<String> jetStreamListStreams(
            @Connection NatsConnection connection,
            @Optional(defaultValue = "false") @DisplayName("Include Internal")
            @Summary("Include internal KV_ and OBJ_ streams (default: false)") boolean includeInternal) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();
        java.util.List<String> names = jsm.getStreamNames();

        java.util.List<String> result;
        if (includeInternal) {
            result = new java.util.ArrayList<>(names);
        } else {
            result = names.stream()
                    .filter(n -> !n.startsWith("KV_") && !n.startsWith("OBJ_"))
                    .collect(java.util.stream.Collectors.toList());
        }

        log.debug("JetStream list streams — {} streams (includeInternal={})", result.size(), includeInternal);
        return result;
    }

    /**
     * Gets detailed info about a JetStream stream.
     * Returns a summary with configuration and state details.
     */
    @DisplayName("JetStream Stream Info")
    @Alias("js-stream-info")
    @org.mule.runtime.extension.api.annotation.param.MediaType("text/plain")
    public String jetStreamStreamInfo(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();
        StreamInfo info = jsm.getStreamInfo(streamName);

        StreamConfiguration config = info.getConfiguration();
        log.debug("JetStream stream info for '{}'", streamName);
        return String.format("stream=%s, subjects=[%s], storage=%s, retention=%s, replicas=%d, messages=%d, bytes=%d, consumers=%d",
                config.getName(),
                String.join(", ", config.getSubjects()),
                config.getStorageType(),
                config.getRetentionPolicy(),
                config.getReplicas(),
                info.getStreamState().getMsgCount(),
                info.getStreamState().getByteCount(),
                info.getStreamState().getConsumerCount());
    }

    /**
     * Purges all messages from a JetStream stream.
     * Returns a summary with the purge result.
     */
    @DisplayName("JetStream Purge Stream")
    @Alias("js-purge-stream")
    @org.mule.runtime.extension.api.annotation.param.MediaType("text/plain")
    public String jetStreamPurgeStream(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();
        io.nats.client.api.PurgeResponse response = jsm.purgeStream(streamName);

        log.info("JetStream stream '{}' purged: {} messages removed", streamName, response.getPurged());
        return String.format("stream=%s, purged=%d, success=%s", streamName, response.getPurged(), response.isSuccess());
    }

    /**
     * Views messages in a JetStream stream by reading directly from the stream.
     * Returns a JSON-formatted string with an array of messages.
     */
    @DisplayName("JetStream View Stream")
    @Alias("js-view-stream")
    @org.mule.runtime.extension.api.annotation.param.MediaType("application/json")
    public String jetStreamViewStream(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName,
            @Optional(defaultValue = "100") @DisplayName("Max Messages")
            @Summary("Maximum number of messages to retrieve") int maxMessages) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();
        StreamInfo info = jsm.getStreamInfo(streamName);

        long firstSeq = info.getStreamState().getFirstSequence();
        long lastSeq = info.getStreamState().getLastSequence();
        long msgCount = info.getStreamState().getMsgCount();

        if (msgCount == 0) {
            log.debug("JetStream view stream '{}' — empty", streamName);
            return "{\"stream\":\"" + streamName + "\",\"count\":0,\"messages\":[]}";
        }

        long limit = Math.min(maxMessages, lastSeq - firstSeq + 1);
        StringBuilder sb = new StringBuilder();
        sb.append("{\"stream\":\"").append(streamName).append("\",");
        sb.append("\"totalMessages\":").append(msgCount).append(",");
        sb.append("\"messages\":[");

        boolean first = true;
        for (long seq = firstSeq; seq <= lastSeq && (seq - firstSeq) < limit; seq++) {
            try {
                MessageInfo mi = jsm.getMessage(streamName, seq);
                if (mi == null) continue;

                if (!first) sb.append(",");
                first = false;

                String data = mi.getData() != null ? new String(mi.getData(), java.nio.charset.StandardCharsets.UTF_8) : "";
                // Escape JSON special characters in data
                data = data.replace("\\", "\\\\").replace("\"", "\\\"")
                           .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");

                sb.append("{\"seq\":").append(mi.getSeq());
                sb.append(",\"subject\":\"").append(mi.getSubject()).append("\"");
                sb.append(",\"time\":\"").append(mi.getTime()).append("\"");
                sb.append(",\"data\":\"").append(data).append("\"");
                sb.append("}");
            } catch (Exception e) {
                log.trace("Skipping seq {} in stream '{}': {}", seq, streamName, e.getMessage());
            }
        }

        sb.append("]}");

        log.debug("JetStream view stream '{}' — returned {} messages", streamName, limit);
        return sb.toString();
    }

    /**
     * Gets a single message from a JetStream stream.
     * Supports retrieval by: sequence number, first/last/next for a subject.
     * Returns a JSON string with the message details.
     */
    @DisplayName("JetStream Get Message")
    @Alias("js-get-message")
    @org.mule.runtime.extension.api.annotation.param.MediaType("application/json")
    public String jetStreamGetMessage(
            @Connection NatsConnection connection,
            @DisplayName("Stream Name") String streamName,
            @Optional @DisplayName("Sequence")
            @Summary("Get message by sequence number") Long sequence,
            @Optional @DisplayName("Last By Subject")
            @Summary("Get the last message for a given subject") String lastBySubject,
            @Optional @DisplayName("First By Subject")
            @Summary("Get the first message for a given subject") String firstBySubject,
            @Optional @DisplayName("Next By Subject")
            @Summary("Get the next message for a subject after a given sequence (requires Sequence)") String nextBySubject) throws Exception {

        JetStreamManagement jsm = connection.jetStreamManagement();

        MessageGetRequest request;
        if (nextBySubject != null && !nextBySubject.isBlank() && sequence != null) {
            request = MessageGetRequest.nextForSubject(sequence, nextBySubject);
        } else if (lastBySubject != null && !lastBySubject.isBlank()) {
            request = MessageGetRequest.lastForSubject(lastBySubject);
        } else if (firstBySubject != null && !firstBySubject.isBlank()) {
            request = MessageGetRequest.firstForSubject(firstBySubject);
        } else if (sequence != null) {
            request = MessageGetRequest.forSequence(sequence);
        } else {
            throw new IllegalArgumentException("Must specify at least one of: sequence, lastBySubject, firstBySubject, or nextBySubject with sequence");
        }

        MessageInfo mi = jsm.getMessage(streamName, request);

        String data = mi.getData() != null ? new String(mi.getData(), java.nio.charset.StandardCharsets.UTF_8) : "";
        data = data.replace("\\", "\\\\").replace("\"", "\\\"")
                   .replace("\n", "\\n").replace("\r", "\\r").replace("\t", "\\t");

        String subject = mi.getSubject() != null ? mi.getSubject() : "";

        String result = String.format(
                "{\"stream\":\"%s\",\"seq\":%d,\"subject\":\"%s\",\"time\":\"%s\",\"data\":\"%s\"}",
                streamName, mi.getSeq(), subject, mi.getTime(), data);

        log.debug("JetStream get message from '{}' — seq {}", streamName, mi.getSeq());
        return result;
    }
}
