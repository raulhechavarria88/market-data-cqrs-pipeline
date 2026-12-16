package dev.rhp.marketdata.query;

import dev.rhp.marketdata.common.Topics;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.function.Function;
import java.util.stream.Collectors;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.ListOffsetsResult;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.stereotype.Component;

/**
 * Rebuilds the read model from the event log: stops the projection, deletes the read model,
 * rewinds the projection's consumer group to the start of the topic and starts it again.
 *
 * <p>Rewinding offsets needs an empty consumer group, so run it with a single query-service
 * instance (or stop the others first).
 */
@Component
class ReadModelRebuilder {

    private static final Logger log = LoggerFactory.getLogger(ReadModelRebuilder.class);

    private final KafkaListenerEndpointRegistry listeners;
    private final KafkaAdmin kafkaAdmin;
    private final ReadModel readModel;

    ReadModelRebuilder(KafkaListenerEndpointRegistry listeners, KafkaAdmin kafkaAdmin, ReadModel readModel) {
        this.listeners = listeners;
        this.kafkaAdmin = kafkaAdmin;
        this.readModel = readModel;
    }

    synchronized void rebuild(String groupId) {
        MessageListenerContainer projection = listeners.getListenerContainer(QuoteProjection.LISTENER_ID);
        if (projection == null) {
            throw new IllegalStateException("Projection listener is not registered");
        }
        projection.stop();
        try {
            readModel.clear();
            rewind(groupId);
            log.info("Read model cleared and consumer group {} rewound; replaying {}", groupId, Topics.VALIDATED);
        } finally {
            projection.start();
        }
    }

    private void rewind(String groupId) {
        try (Admin admin = Admin.create(kafkaAdmin.getConfigurationProperties())) {
            var partitions = admin.describeTopics(List.of(Topics.VALIDATED))
                    .allTopicNames().get().get(Topics.VALIDATED).partitions().stream()
                    .map(p -> new TopicPartition(Topics.VALIDATED, p.partition()))
                    .collect(Collectors.toMap(Function.identity(), tp -> OffsetSpec.earliest()));
            Map<TopicPartition, ListOffsetsResult.ListOffsetsResultInfo> earliest =
                    admin.listOffsets(partitions).all().get();
            Map<TopicPartition, OffsetAndMetadata> reset = earliest.entrySet().stream()
                    .collect(Collectors.toMap(Map.Entry::getKey, e -> new OffsetAndMetadata(e.getValue().offset())));
            admin.alterConsumerGroupOffsets(groupId, reset).all().get();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while rewinding " + groupId, e);
        } catch (ExecutionException e) {
            throw new IllegalStateException("Could not rewind consumer group " + groupId
                    + " (is another query-service instance still consuming?)", e.getCause());
        }
    }
}
