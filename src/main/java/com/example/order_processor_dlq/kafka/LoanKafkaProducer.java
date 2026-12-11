package com.example.order_processor_dlq.kafka;

import com.example.order_processor_dlq.kafka.dto.LoanKafkaEvent;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

@Service
public class LoanKafkaProducer {

    private static final Logger log = LoggerFactory.getLogger(LoanKafkaProducer.class);
    private final KafkaTemplate<String, LoanKafkaEvent> kafkaTemplate;

    @Value("${app.kafka.topic.eventos}")
    private String topicEventos;

    @Value("${app.kafka.topic.alertas}")
    private String topicAlertas;

    public LoanKafkaProducer(KafkaTemplate<String, LoanKafkaEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void publicarEventoPrestamo(LoanKafkaEvent event) {
        log.info("Publicando evento de préstamo en tópico [{}]: ID={}, Cliente={}, Monto={}",
                topicEventos, event.getLoanId(), event.getClientName(), event.getAmount());

        kafkaTemplate.send(topicEventos, event.getLoanId(), event)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Fallo al enviar evento a [{}]: {}", topicEventos, ex.getMessage());
                    } else {
                        log.info("Evento entregado en [{}] partición={} offset={}",
                                topicEventos, result.getRecordMetadata().partition(), result.getRecordMetadata().offset());
                    }
                });

        if (event.getAmount() != null && event.getAmount() >= 500000) {
            event.setEventType("ALERTA_MONTO_ALTO");
            kafkaTemplate.send(topicAlertas, event.getLoanId(), event);
            log.warn("Alerta de monto alto publicada en tópico [{}] para préstamo ID={}", topicAlertas, event.getLoanId());
        }
    }
}