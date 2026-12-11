package com.example.order_processor_dlq.kafka;

import com.example.order_processor_dlq.kafka.dto.LoanKafkaEvent;
import jakarta.validation.Valid;
import org.apache.kafka.clients.admin.*;
import org.apache.kafka.common.config.ConfigResource;
import org.apache.kafka.common.config.TopicConfig;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaAdmin;
import org.springframework.web.bind.annotation.*;

import java.util.*;
import java.util.concurrent.ExecutionException;
import java.util.stream.Collectors;

@RestController
@RequestMapping("/api/kafka")
public class KafkaAdminController {

    private final KafkaAdmin kafkaAdmin;
    private final LoanKafkaProducer loanKafkaProducer;

    public KafkaAdminController(KafkaAdmin kafkaAdmin, LoanKafkaProducer loanKafkaProducer) {
        this.kafkaAdmin = kafkaAdmin;
        this.loanKafkaProducer = loanKafkaProducer;
    }

    @PostMapping("/eventos")
    public ResponseEntity<?> publicarEvento(@Valid @RequestBody LoanKafkaEvent event) {
        loanKafkaProducer.publicarEventoPrestamo(event);
        return ResponseEntity.ok(Map.of(
                "mensaje", "Evento publicado en Apache Kafka correctamente",
                "loanId", event.getLoanId(),
                "monto", event.getAmount()
        ));
    }

    @GetMapping("/topics")
    public ResponseEntity<?> listarTopicos() throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            Set<String> names = adminClient.listTopics().names().get();
            Map<String, TopicDescription> descriptions = adminClient.describeTopics(names).allTopicNames().get();

            var result = descriptions.values().stream()
                    .filter(desc -> !desc.isInternal())
                    .map(desc -> {
                        Map<String, Object> info = new LinkedHashMap<>();
                        info.put("nombre", desc.name());
                        info.put("particiones", desc.partitions().size());
                        info.put("replicas", desc.partitions().isEmpty() ? 0 : desc.partitions().get(0).replicas().size());
                        return info;
                    })
                    .collect(Collectors.toList());

            return ResponseEntity.ok(result);
        }
    }

    @PostMapping("/topics")
    public ResponseEntity<?> crearTopico(
            @RequestParam String nombre,
            @RequestParam(defaultValue = "2") int particiones,
            @RequestParam(defaultValue = "604800000") String retentionMs) throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            NewTopic newTopic = new NewTopic(nombre, particiones, (short) 1)
                    .configs(Map.of(TopicConfig.RETENTION_MS_CONFIG, retentionMs));

            adminClient.createTopics(Collections.singletonList(newTopic)).all().get();

            return ResponseEntity.ok(Map.of(
                    "mensaje", "Tópico creado exitosamente",
                    "topico", nombre,
                    "particiones", particiones,
                    "retentionMs", retentionMs
            ));
        }
    }

    @PutMapping("/topics/{nombre}")
    public ResponseEntity<?> modificarTopico(
            @PathVariable String nombre,
            @RequestParam(required = false) Integer nuevasParticiones,
            @RequestParam(required = false) String retentionMs) throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            if (nuevasParticiones != null) {
                adminClient.createPartitions(Map.of(nombre, NewPartitions.increaseTo(nuevasParticiones))).all().get();
            }
            if (retentionMs != null) {
                ConfigResource resource = new ConfigResource(ConfigResource.Type.TOPIC, nombre);
                AlterConfigOp op = new AlterConfigOp(
                        new ConfigEntry(TopicConfig.RETENTION_MS_CONFIG, retentionMs),
                        AlterConfigOp.OpType.SET
                );
                adminClient.incrementalAlterConfigs(Map.of(resource, Collections.singletonList(op))).all().get();
            }
            return ResponseEntity.ok(Map.of(
                    "mensaje", "Configuración de tópico actualizada",
                    "topico", nombre
            ));
        }
    }

    @DeleteMapping("/topics/{nombre}")
    public ResponseEntity<?> eliminarTopico(@PathVariable String nombre)
            throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            adminClient.deleteTopics(Collections.singletonList(nombre)).all().get();
            return ResponseEntity.ok(Map.of(
                    "mensaje", "Tópico eliminado correctamente",
                    "topico", nombre
            ));
        }
    }

    @GetMapping("/consumer-groups")
    public ResponseEntity<?> listarConsumerGroups()
            throws ExecutionException, InterruptedException {
        try (AdminClient adminClient = AdminClient.create(kafkaAdmin.getConfigurationProperties())) {
            Collection<ConsumerGroupListing> groups = adminClient.listConsumerGroups().all().get();
            var response = groups.stream().map(g -> {
                Map<String, Object> item = new LinkedHashMap<>();
                item.put("groupId", g.groupId());
                item.put("estado", g.state().map(Enum::name).orElse("UNKNOWN"));
                return item;
            }).collect(Collectors.toList());

            return ResponseEntity.ok(response);
        }
    }
}