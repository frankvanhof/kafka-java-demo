package nl.demo.kafka_notificaties;

import org.springframework.context.annotation.Profile;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@Profile("producer")
public class ProducerController {

    private final KafkaTemplate<String, NotificatieEvent> kafkaTemplate;
    private final Map<String, Map<String, Object>> dataStore = new ConcurrentHashMap<>();

    public ProducerController(KafkaTemplate<String, NotificatieEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        dataStore.put("101", Map.of("status", "Initieel", "bedrag", 250.00));
    }

    // 1. Endpoint voor consumers om de actuele data op te halen
    @GetMapping("/api/data/{itemId}")
    public Map<String, Object> getData(@PathVariable String itemId) {
        return dataStore.getOrDefault(itemId, Map.of("error", "Niet gevonden"));
    }

    // 2. Endpoint om een wijziging te simuleren en een Kafka-notificatie te sturen
    @PostMapping("/trigger/{itemId}/{nieuweStatus}")
    public String updateAndNotify(@PathVariable String itemId, @PathVariable String nieuweStatus) {
        dataStore.put(itemId, Map.of("status", nieuweStatus, "bedrag", 499.95));

        NotificatieEvent event = new NotificatieEvent("DATA_CHANGED", itemId);
        kafkaTemplate.send("notificaties", itemId, event);

        return "Data bijgewerkt en Kafka-notificatie verstuurd voor item " + itemId;
    }
}