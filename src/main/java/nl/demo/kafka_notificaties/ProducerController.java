package nl.demo.kafka_notificaties;

import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;

@RestController
@Profile("producer")
public class ProducerController {

    public record ItemResponse(String itemId, BigDecimal bedrag, String status, String melding) {}

    private final KafkaTemplate<String, NotificatieEvent> kafkaTemplate;
    private final Map<String, ItemResponse> database = new ConcurrentHashMap<>();
    private final Set<String> verwijderdeItems = ConcurrentHashMap.newKeySet();

    public ProducerController(KafkaTemplate<String, NotificatieEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    @PostMapping("/trigger/{itemId}/{status}")
    public ResponseEntity<String> triggerWijziging(@PathVariable String itemId, @PathVariable String status) {
        verwijderdeItems.remove(itemId);
        database.put(itemId, new ItemResponse(itemId, new BigDecimal("499.95"), status, null));

        NotificatieEvent cloudEvent = NotificatieEvent.dataChanged(itemId);
        kafkaTemplate.send("notificaties", itemId, cloudEvent);

        System.out.println("[Producer] Wijzigings-CloudEvent verstuurd (id=" + cloudEvent.id() + ", subject=" + itemId + ")");
        return ResponseEntity.ok("CloudEvent (gewijzigd) gepubliceerd voor item " + itemId + " (eventId: " + cloudEvent.id() + ")\n");
    }

    @DeleteMapping("/trigger/{itemId}")
    public ResponseEntity<String> triggerVerwijdering(@PathVariable String itemId) {
        database.remove(itemId);
        verwijderdeItems.add(itemId);

        NotificatieEvent cloudEvent = NotificatieEvent.itemVerwijderd(itemId);
        kafkaTemplate.send("notificaties", itemId, cloudEvent);

        System.out.println("[Producer] Verwijder-CloudEvent verstuurd (id=" + cloudEvent.id() + ", subject=" + itemId + ")");
        return ResponseEntity.ok("CloudEvent (verwijderd) gepubliceerd voor item " + itemId + " (eventId: " + cloudEvent.id() + ")\n");
    }

    @GetMapping("/api/data/{itemId}")
    public ResponseEntity<ItemResponse> getActueleData(@PathVariable String itemId) {
        if (verwijderdeItems.contains(itemId)) {
            return ResponseEntity.status(HttpStatus.GONE)
                    .body(new ItemResponse(itemId, null, "VERWIJDERD", "Item is definitief verwijderd"));
        }

        ItemResponse data = database.get(itemId);
        if (data == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(new ItemResponse(itemId, null, "ONBEKEND", "Geen actuele data gevonden voor item " + itemId));
        }

        return ResponseEntity.ok(data);
    }
}
