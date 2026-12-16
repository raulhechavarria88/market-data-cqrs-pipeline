package dev.rhp.marketdata.ingest;

import dev.rhp.marketdata.common.QuoteValidator;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;

@SpringBootApplication
public class IngestServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(IngestServiceApplication.class, args);
    }

    @Bean
    QuoteValidator quoteValidator() {
        return new QuoteValidator();
    }
}
