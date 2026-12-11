package com.example.order_processor_dlq.controller;

import org.apache.kafka.clients.admin.AdminClient;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.admin.AlterConfigOp;
import org.apache.kafka.clients.admin.ConfigEntry;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.common.config.ConfigResource;
import org.springframework.amqp.core.AmqpAdmin;
import org.springframework.amqp.core.Binding;
import org.springframework.amqp.core.DirectExchange;
import org.springframework.amqp.core.Exchange;
import org.springframework.amqp.core.FanoutExchange;
import org.springframework.amqp.core.Queue;
import org.springframework.amqp.core.TopicExchange;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Collection;
import java.util.Collections;
import java.util.Map;
import java.util.Properties;
import java.util.Set;

@RestController
@RequestMapping("/api/admin")
@CrossOrigin(origins = "*")
public class ClusterAdminController {

    private final AmqpAdmin amqpAdmin;

    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;

    public ClusterAdminController(AmqpAdmin amqpAdmin) {
        this.amqpAdmin = amqpAdmin;
    }

    @PostMapping("/rabbitmq/queues")
    public ResponseEntity<?> createQueue(@RequestBody Map<String, String> body) {
        String name = body.get("name");
        amqpAdmin.declareQueue(new Queue(name, true));
        return ResponseEntity.ok(Map.of("message", "Cola creada en cluster RabbitMQ: " + name));
    }

    @DeleteMapping("/rabbitmq/queues/{name}")
    public ResponseEntity<?> deleteQueue(@PathVariable String name) {
        amqpAdmin.deleteQueue(name);
        return ResponseEntity.ok(Map.of("message", "Cola eliminada de RabbitMQ: " + name));
    }

    @PostMapping("/rabbitmq/exchanges")
    public ResponseEntity<?> createExchange(@RequestBody Map<String, String> body) {
        String name = body.get("name");
        String type = body.getOrDefault("type", "direct").toLowerCase();
        Exchange exchange;
        if ("topic".equals(type)) {
            exchange = new TopicExchange(name, true, false);
        } else if ("fanout".equals(type)) {
            exchange = new FanoutExchange(name, true, false);
        } else {
            exchange = new DirectExchange(name, true, false);
        }
        amqpAdmin.declareExchange(exchange);
        return ResponseEntity.ok(Map.of("message", "Exchange (" + type + ") creado: " + name));
    }

    @DeleteMapping("/rabbitmq/exchanges/{name}")
    public ResponseEntity<?> deleteExchange(@PathVariable String name) {
        amqpAdmin.deleteExchange(name);
        return ResponseEntity.ok(Map.of("message", "Exchange eliminado de RabbitMQ: " + name));
    }

    @PostMapping("/rabbitmq/bindings")
    public ResponseEntity<?> createBinding(@RequestBody Map<String, String> body) {
        String queue = body.get("queue");
        String exchange = body.get("exchange");
        String routingKey = body.getOrDefault("routingKey", "");
        Binding binding = new Binding(queue, Binding.DestinationType.QUEUE, exchange, routingKey, null);
        amqpAdmin.declareBinding(binding);
        return ResponseEntity.ok(Map.of("message", "Binding creado: " + exchange + " -> " + queue + " [" + routingKey + "]"));
    }

    private AdminClient getKafkaAdmin() {
        Properties props = new Properties();
        props.put(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        return AdminClient.create(props);
    }

    @GetMapping("/kafka/topics")
    public ResponseEntity<?> listTopics() {
        try (AdminClient admin = getKafkaAdmin()) {
            Set<String> topics = admin.listTopics().names().get();
            return ResponseEntity.ok(topics);
        } catch (Exception e) {
            return ResponseEntity.internalServerError().body(Map.of("error", e.getMessage()));
        }
    }

    @PostMapping("/kafka/topics")
    public ResponseEntity<?> createTopic(@RequestBody Map<String, Object> body) {
        String name = body.get("name").toString();
        int partitions = Integer.parseInt(body.getOrDefault("partitions", 3).toString());
        short replication = Short.parseShort(body.getOrDefault("replication", 1).toString());
        try (AdminClient admin = getKafkaAdmin()) {
            NewTopic topic = new NewTopic(name, partitions, replication);
            admin.createTopics(Collections.singleton(topic)).all().get();
            return ResponseEntity.ok(Map.of("message", "Topico Kafka creado: " + name));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @PutMapping("/kafka/topics/{name}/config")
    public ResponseEntity<?> updateTopicConfig(@PathVariable String name, @RequestBody Map<String, String> body) {
        String key = body.getOrDefault("key", "retention.ms");
        String value = body.getOrDefault("value", "86400000");
        try (AdminClient admin = getKafkaAdmin()) {
            ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, name);
            AlterConfigOp op = new AlterConfigOp(new ConfigEntry(key, value), AlterConfigOp.OpType.SET);
            Map<ConfigResource, Collection<AlterConfigOp>> configs =
                    Collections.singletonMap(resource, Collections.singletonList(op));
            admin.incrementalAlterConfigs(configs).all().get();
            return ResponseEntity.ok(Map.of("message", "Configuracion actualizada en " + name + ": " + key + "=" + value));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }

    @DeleteMapping("/kafka/topics/{name}")
    public ResponseEntity<?> deleteTopic(@PathVariable String name) {
        try (AdminClient admin = getKafkaAdmin()) {
            admin.deleteTopics(Collections.singleton(name)).all().get();
            return ResponseEntity.ok(Map.of("message", "Topico Kafka eliminado: " + name));
        } catch (Exception e) {
            return ResponseEntity.badRequest().body(Map.of("error", e.getMessage()));
        }
    }
}