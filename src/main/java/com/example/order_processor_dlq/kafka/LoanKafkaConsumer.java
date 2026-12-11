package com.example.order_processor_dlq.kafka;

import com.example.order_processor_dlq.kafka.dto.LoanKafkaEvent;
import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

import java.util.Set;

@Service
public class LoanKafkaConsumer {

    private static final Logger log = LoggerFactory.getLogger(LoanKafkaConsumer.class);
    private final Validator validator;

    public LoanKafkaConsumer(Validator validator) {
        this.validator = validator;
    }

    @KafkaListener(topics = "${app.kafka.topic.eventos}", groupId = "loan-eventos-group")
    public void consumirEventoPrestamo(LoanKafkaEvent event) {
        validarPayload(event);
        log.info("[Consumer Group: loan-eventos-group] Procesando préstamo ID={} | Cliente={} | Estado={}",
                event.getLoanId(), event.getClientName(), event.getStatus());
    }

    @KafkaListener(topics = "${app.kafka.topic.alertas}", groupId = "loan-alertas-group")
    public void consumirAlertaPrestamo(LoanKafkaEvent event) {
        validarPayload(event);
        log.warn("[Consumer Group: loan-alertas-group] ALERTA RECIBIDA para préstamo ID={} | Monto={}",
                event.getLoanId(), event.getAmount());
    }

    private void validarPayload(LoanKafkaEvent event) {
        if (event == null) {
            throw new IllegalArgumentException("Payload de evento Kafka nulo");
        }
        Set<ConstraintViolation<LoanKafkaEvent>> violations = validator.validate(event);
        if (!violations.isEmpty()) {
            throw new IllegalArgumentException("Evento Kafka inválido: " + violations.iterator().next().getMessage());
        }
    }
}