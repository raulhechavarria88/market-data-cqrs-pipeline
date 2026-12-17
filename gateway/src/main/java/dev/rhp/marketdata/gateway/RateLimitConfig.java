package dev.rhp.marketdata.gateway;

import java.net.InetSocketAddress;
import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.cloud.gateway.support.ipresolver.XForwardedRemoteAddressResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

@Configuration
class RateLimitConfig {

    /**
     * Rate limits per caller: the token subject when there is one, otherwise the client IP.
     * The IP comes from X-Forwarded-For, trusting exactly one proxy (the dashboard's nginx), so a
     * client cannot pick its own key by sending the header itself.
     */
    @Bean
    KeyResolver callerKeyResolver() {
        var ipResolver = XForwardedRemoteAddressResolver.maxTrustedIndex(1);
        return exchange -> exchange.getPrincipal()
                .map(principal -> "user:" + principal.getName())
                .switchIfEmpty(Mono.fromSupplier(() -> {
                    InetSocketAddress address = ipResolver.resolve(exchange);
                    return "ip:" + (address == null ? "unknown" : address.getAddress().getHostAddress());
                }));
    }
}
