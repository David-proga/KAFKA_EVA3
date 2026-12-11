package com.example.order_processor_dlq;

import org.springframework.amqp.rabbit.annotation.RabbitListener;
import org.springframework.stereotype.Component;

@Component
public class LoanConsumer {

    @RabbitListener(queues = RabbitMQConfig.LOANS_QUEUE)
    public void consumeLoan(String message) {
        System.out.println(" Solicitud bancaria recibida: " + message);
        
        // Si el administrador rechazó el crédito, forzamos el envío a DLQ
        if (message.contains("RECHAZADO")) {
            System.out.println(" Crédito RECHAZADO por riesgo. Derivando a la cola de historial (DLQ)...");
            throw new RuntimeException("Crédito denegado");
        }
        
        System.out.println("Crédito APROBADO procesado exitosamente.");
    }
}