package com.example.order_processor_dlq;

import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.rabbit.core.RabbitAdmin;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.web.bind.annotation.*;
import java.util.*;

@RestController
@RequestMapping("/api/queues")
@CrossOrigin(origins = "http://localhost:5173")
public class QueueController {

    @Autowired
    private AmqpAdmin amqpAdmin;

    private List<String> activeQueues = new ArrayList<>(Arrays.asList(
            RabbitMQConfig.LOANS_QUEUE, RabbitMQConfig.DLQ_QUEUE, 
            RabbitMQConfig.PYMES_QUEUE, RabbitMQConfig.PERSONAS_QUEUE
    ));

    @GetMapping("/list")
    public List<Map<String, Object>> getQueuesStatus() {
        List<Map<String, Object>> queueList = new ArrayList<>();
        for (String queueName : activeQueues) {
            Map<String, Object> info = new HashMap<>();
            info.put("name", queueName);
            Properties props = amqpAdmin.getQueueProperties(queueName);
            if (props != null) {
                info.put("messages", props.get(RabbitAdmin.QUEUE_MESSAGE_COUNT));
                info.put("status", "Operativa");
            } else {
                info.put("messages", 0);
                info.put("status", "Inactiva");
            }
            queueList.add(info);
        }
        return queueList;
    }

    // --- GESTIÓN DE COLAS ---
    @PostMapping("/create")
    public Map<String, String> createQueue(@RequestBody Map<String, String> payload) {
        String queueName = payload.get("queueName");
        amqpAdmin.declareQueue(new Queue(queueName, true));
        if (!activeQueues.contains(queueName)) activeQueues.add(queueName);
        return Map.of("status", "Cola creada");
    }

    @DeleteMapping("/delete/{queueName}")
    public Map<String, String> deleteQueue(@PathVariable String queueName) {
        amqpAdmin.deleteQueue(queueName);
        activeQueues.remove(queueName);
        return Map.of("status", "Cola eliminada");
    }

    // --- GESTIÓN DE EXCHANGES ---
    @PostMapping("/exchange/create")
    public Map<String, String> createExchange(@RequestBody Map<String, String> payload) {
        String exchangeName = payload.get("exchangeName");
        amqpAdmin.declareExchange(new DirectExchange(exchangeName, true, false));
        return Map.of("status", "Exchange creado");
    }

    @DeleteMapping("/exchange/delete/{exchangeName}")
    public Map<String, String> deleteExchange(@PathVariable String exchangeName) {
        amqpAdmin.deleteExchange(exchangeName);
        return Map.of("status", "Exchange eliminado");
    }

    // --- GESTIÓN DE BINDINGS ---
    @PostMapping("/binding/create")
    public Map<String, String> createBinding(@RequestBody Map<String, String> payload) {
        String queue = payload.get("queueName");
        String exchange = payload.get("exchangeName");
        String routingKey = payload.get("routingKey");
        
        Binding binding = new Binding(queue, Binding.DestinationType.QUEUE, exchange, routingKey, null);
        amqpAdmin.declareBinding(binding);
        return Map.of("status", "Binding (Enlace) creado");
    }
}