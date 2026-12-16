package dev.rhp.marketdata.ingest;

import dev.rhp.marketdata.common.QuoteValidator;
import dev.rhp.marketdata.common.Topics;
import java.time.Clock;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class IngestServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(IngestServiceApplication.class, args);
    }

    @Bean
    QuoteValidator quoteValidator() {
        return new QuoteValidator();
    }

    @Bean
    Clock clock() {
        return Clock.systemUTC();
    }

    // Partition counts must match across the pipeline: quotes are keyed by symbol, and the read
    // side relies on every quote for a symbol arriving on the same partition, in order.
    @Bean
    NewTopic rawTopic() {
        return TopicBuilder.name(Topics.RAW).partitions(Topics.PARTITIONS).build();
    }

    @Bean
    NewTopic validatedTopic() {
        return TopicBuilder.name(Topics.VALIDATED).partitions(Topics.PARTITIONS).build();
    }

    @Bean
    NewTopic deadLetterTopic() {
        return TopicBuilder.name(Topics.DEAD_LETTER).partitions(1).build();
    }
}
