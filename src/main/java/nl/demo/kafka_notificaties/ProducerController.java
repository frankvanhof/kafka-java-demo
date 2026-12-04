package nl.demo.kafka_notificaties;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

@RestController
public class ProducerController {

    private final KafkaTemplate<String, NotificatieEvent> kafkaTemplate;
    private final Map<String, Map<String, Object>> database = new ConcurrentHashMap<>();

    public ProducerController(KafkaTemplate<String, NotificatieEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/trigger/{itemId}/{status}")
    public String triggerWijziging(@PathVariable String itemId, @PathVariable String status) {
        database.put(itemId, Map.of(
                "itemId", itemId,
                "bedrag", 499.95,
                "status", status
        ));

        NotificatieEvent cloudEvent = NotificatieEvent.dataChanged(itemId);
        kafkaTemplate.send("notificaties", itemId, cloudEvent);

        System.out.println("[Producer] CloudEvent verstuurd (id=" + cloudEvent.id() + ", subject=" + itemId + ")");
        return "CloudEvent gepubliceerd voor item " + itemId + " (eventId: " + cloudEvent.id() + ")\n";
    }

    @GetMapping("/api/data/{itemId}")
    public Map<String, Object> getActueleData(@PathVariable String itemId) {
        return database.getOrDefault(itemId, Map.of("itemId", itemId, "status", "Onbekend"));
    }
}
