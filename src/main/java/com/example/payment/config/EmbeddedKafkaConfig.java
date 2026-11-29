package com.example.payment.config;

import java.util.List;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.kafka.autoconfigure.KafkaConnectionDetails;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.test.EmbeddedKafkaKraftBroker;

@Configuration
@Profile("local-poc")
public class EmbeddedKafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(EmbeddedKafkaConfig.class);

    /** Creates the local KRaft broker and payment-status topic. */
    @Bean
    public EmbeddedKafkaKraftBroker embeddedKafkaBroker() {
        return new EmbeddedKafkaKraftBroker(
                1,
                3,
                KafkaTopics.PAYMENT_COMMANDS,
                KafkaTopics.PAYMENT_STATUS_EVENTS
        );
    }

    /** Exposes the embedded broker address to Spring Kafka. */
    @Bean
    public KafkaConnectionDetails embeddedKafkaConnectionDetails(EmbeddedKafkaKraftBroker broker) {
        String addresses = broker.getBrokersAsString();
        log.info("Embedded KRaft Kafka started at {}", addresses);
        return new KafkaConnectionDetails() {
            @Override
            public List<String> getBootstrapServers() {
                return List.of(addresses.split(","));
            }
        };
    }
}
