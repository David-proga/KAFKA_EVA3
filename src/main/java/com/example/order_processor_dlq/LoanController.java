package com.example.order_processor_dlq;

import com.example.order_processor_dlq.kafka.LoanKafkaProducer;
import com.example.order_processor_dlq.kafka.dto.LoanKafkaEvent;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;

import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RestController
@RequestMapping("/api/loans")
@CrossOrigin(origins = "http://localhost:5173")
public class LoanController {

    @Autowired
    private RabbitTemplate rabbitTemplate;

    @Autowired
    private LoanRepository loanRepository;

    @Autowired
    private LoanKafkaProducer loanKafkaProducer;

    // 1. Cliente envía solicitud -> Guarda en RDS (PostgreSQL) y publica evento en Kafka
    @PostMapping("/request")
    public Map<String, String> requestLoan(@RequestBody LoanRequest loanRequest) {
        loanRequest.setStatus("PENDIENTE");
        LoanRequest savedLoan = loanRepository.save(loanRequest);

        // Publicar evento de creación en Apache Kafka
        Double monto = savedLoan.getAmount() != null ? Double.valueOf(savedLoan.getAmount().toString()) : 0.0;
        LoanKafkaEvent kafkaEvent = new LoanKafkaEvent(
                String.valueOf(savedLoan.getId()),
                savedLoan.getRut(),
                monto,
                "PENDIENTE",
                "SOLICITUD_CREADA"
        );
        loanKafkaProducer.publicarEventoPrestamo(kafkaEvent);

        Map<String, String> response = new HashMap<>();
        response.put("status", "Solicitud guardada en base de datos y publicada en Kafka");
        return response;
    }

    // 2. Admin pide la lista de solicitudes pendientes
    @GetMapping("/pending")
    public List<LoanRequest> getPendingLoans() {
        return loanRepository.findByStatus("PENDIENTE");
    }

    // 3. Admin procesa la solicitud -> Actualiza BD, enruta en RabbitMQ y publica evento en Kafka
    @PostMapping("/process/{id}")
    public Map<String, String> processLoan(@PathVariable Long id, @RequestBody Map<String, String> payload) {
        String status = payload.get("status");
        String clientType = payload.get("clientType");

        LoanRequest loan = loanRepository.findById(id)
                .orElseThrow(() -> new RuntimeException("Solicitud no encontrada"));
        loan.setStatus(status);
        loanRepository.save(loan);

        // Preparamos el mensaje para RabbitMQ
        String message = String.format("RUT: %s | Tipo: %s | Monto: $%s | Estado: %s | Hora: %s",
                loan.getRut(), clientType, loan.getAmount(), status,
                LocalDateTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss")));

        // Enrutamiento RabbitMQ
        if (status.equals("RECHAZADO")) {
            rabbitTemplate.convertAndSend(RabbitMQConfig.LOANS_EXCHANGE, RabbitMQConfig.LOANS_ROUTING_KEY, message);
        } else if (clientType.equals("Pyme")) {
            rabbitTemplate.convertAndSend(RabbitMQConfig.LOANS_EXCHANGE, RabbitMQConfig.PYMES_ROUTING_KEY, message);
        } else if (clientType.equals("Persona")) {
            rabbitTemplate.convertAndSend(RabbitMQConfig.LOANS_EXCHANGE, RabbitMQConfig.PERSONAS_ROUTING_KEY, message);
        }

        // Publicar evento de resolución en Apache Kafka
        Double monto = loan.getAmount() != null ? Double.valueOf(loan.getAmount().toString()) : 0.0;
        LoanKafkaEvent kafkaEvent = new LoanKafkaEvent(
                String.valueOf(loan.getId()),
                loan.getRut(),
                monto,
                status,
                "SOLICITUD_PROCESADA_" + clientType.toUpperCase()
        );
        loanKafkaProducer.publicarEventoPrestamo(kafkaEvent);

        Map<String, String> response = new HashMap<>();
        response.put("status", "Evaluación completada y enviada a AWS (RabbitMQ + Kafka)");
        response.put("message", message);
        return response;
    }

    // 4. Endpoint para forzar el fallo y registrar en Logs / DLQ con datos dinámicos
    @PostMapping("/force-dlq-test")
    public Map<String, String> forceDlqTest(@RequestBody(required = false) Map<String, String> payload) {
        int randomId = (int) (Math.random() * 90000) + 10000;
        int randomAmount = (int) (Math.random() * 8000000) + 1000000;

        String clientRut = (payload != null && payload.containsKey("rut"))
                ? payload.get("rut")
                : "22." + randomId + "-K";

        String message = String.format("RUT: %s | Monto: $%d | ERROR_FORZADO_PRUEBA_DLQ | Hora: %s",
                clientRut, randomAmount, LocalDateTime.now().format(DateTimeFormatter.ofPattern("HH:mm:ss")));

        System.err.println("⚠️ [ALERTA DE SISTEMA] Simulando caída de servicio para el RUT: " + clientRut);
        System.err.println("📤 Enviando mensaje a la cola principal para provocar rechazo asíncrono...");

        rabbitTemplate.convertAndSend(RabbitMQConfig.LOANS_EXCHANGE, RabbitMQConfig.LOANS_ROUTING_KEY, message);

        Map<String, String> response = new HashMap<>();
        response.put("status", "Fallo forzado enviado a RabbitMQ para prueba de DLQ");
        response.put("rut", clientRut);
        return response;
    }

    @GetMapping("/status")
    public Map<String, String> getStatus() {
        Map<String, String> status = new HashMap<>();
        status.put("backend", "Online");
        return status;
    }
}