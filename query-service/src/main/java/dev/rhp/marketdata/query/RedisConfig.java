package dev.rhp.marketdata.query;

import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.connection.RedisConnectionFactory;
import org.springframework.data.redis.listener.ChannelTopic;
import org.springframework.data.redis.listener.RedisMessageListenerContainer;
import org.springframework.scheduling.annotation.EnableScheduling;

@Configuration
@EnableScheduling
class RedisConfig {

    @Bean
    RedisMessageListenerContainer quoteUpdatesListener(RedisConnectionFactory connections, QuoteStreamController stream) {
        var container = new RedisMessageListenerContainer();
        container.setConnectionFactory(connections);
        container.addMessageListener(stream, new ChannelTopic(ReadModel.UPDATES_CHANNEL));
        return container;
    }
}
