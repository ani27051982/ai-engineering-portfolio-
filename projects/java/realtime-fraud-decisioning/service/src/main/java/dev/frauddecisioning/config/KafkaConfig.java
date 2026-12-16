package dev.frauddecisioning.config;

import com.fasterxml.jackson.databind.ObjectMapper;
import dev.frauddecisioning.events.DecisionEventSink;
import dev.frauddecisioning.events.KafkaDecisionEventSink;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.KafkaTemplate;

/** Publishes every decision event to Kafka when the {@code kafka} profile is active. */
@Configuration(proxyBeanMethods = false)
@Profile("kafka")
public class KafkaConfig {

    @Bean
    NewTopic decisionsTopic(FraudProperties props) {
        return TopicBuilder.name(props.kafka().topic()).partitions(3).replicas(1).build();
    }

    @Bean
    DecisionEventSink kafkaDecisionEventSink(KafkaTemplate<String, String> template, ObjectMapper mapper,
                                             FraudProperties props) {
        return new KafkaDecisionEventSink(template, mapper, props.kafka().topic());
    }
}
