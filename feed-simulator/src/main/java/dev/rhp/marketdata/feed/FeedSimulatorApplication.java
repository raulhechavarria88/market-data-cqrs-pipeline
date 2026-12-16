package dev.rhp.marketdata.feed;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.scheduling.annotation.EnableScheduling;

@SpringBootApplication
@EnableScheduling
public class FeedSimulatorApplication {
    public static void main(String[] args) {
        SpringApplication.run(FeedSimulatorApplication.class, args);
    }
}
