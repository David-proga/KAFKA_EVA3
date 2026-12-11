package com.example.order_processor_dlq.kafka;

import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.TopicConfig;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.listener.DefaultErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Configuration
public class KafkaConfig {

    private static final Logger log = LoggerFactory.getLogger(KafkaConfig.class);

    @Value("${app.kafka.topic.eventos}")
    private String topicEventos;

    @Value("${app.kafka.topic.alertas}")
    private String topicAlertas;

    @Bean
    public NewTopic prestamosEventosTopic() {
        return TopicBuilder.name(topicEventos)
                .partitions(3)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "604800000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_DELETE)
                .build();
    }

    @Bean
    public NewTopic prestamosAlertasTopic() {
        return TopicBuilder.name(topicAlertas)
                .partitions(2)
                .replicas(1)
                .config(TopicConfig.RETENTION_MS_CONFIG, "86400000")
                .config(TopicConfig.CLEANUP_POLICY_CONFIG, TopicConfig.CLEANUP_POLICY_COMPACT)
                .build();
    }

    @Bean
    public DefaultErrorHandler kafkaErrorHandler() {
        FixedBackOff backOff = new FixedBackOff(2000L, 2L);
        return new DefaultErrorHandler((record, exception) -> {
            log.error("Error definitivo procesando evento Kafka en tópico [{}], partición [{}], offset [{}]: {}",
                    record.topic(), record.partition(), record.offset(), exception.getMessage());
        }, backOff);
    }
}