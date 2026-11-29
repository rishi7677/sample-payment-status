package com.example.payment.config;

import com.github.fppt.jedismock.RedisServer;
import java.io.IOException;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.data.redis.autoconfigure.DataRedisConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

@Configuration
@Profile("local-poc")
public class EmbeddedRedisConfig {

    private static final Logger log = LoggerFactory.getLogger(EmbeddedRedisConfig.class);

    /** Starts a mock Redis server for the local-poc profile and stops it with the bean lifecycle. */
    @Bean(destroyMethod = "stop")
    public RedisServer embeddedRedisServer() throws IOException {
        RedisServer server = RedisServer.newRedisServer().start();
        log.info("Embedded Redis (jedis-mock) started at {}:{}", server.getHost(), server.getBindPort());
        return server;
    }

    /** Exposes the embedded Redis host and port to Spring Data Redis. */
    @Bean
    public DataRedisConnectionDetails embeddedRedisConnectionDetails(RedisServer server) {
        return new DataRedisConnectionDetails() {
            @Override
            public Standalone getStandalone() {
                return Standalone.of(server.getHost(), server.getBindPort());
            }
        };
    }
}
