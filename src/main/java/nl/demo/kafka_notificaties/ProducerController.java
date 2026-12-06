package nl.demo.kafka_notificaties;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.web.bind.annotation.*;

import java.math.BigDecimal;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ThreadLocalRandom;

@RestController
@Profile("producer")
public class ProducerController {

    public record ItemResponse(String itemId, BigDecimal bedrag, String status, String bijgewerktOp, String melding) {}

    private final KafkaTemplate<String, NotificatieEvent> kafkaTemplate;
    private final Map<String, ItemResponse> database = new ConcurrentHashMap<>();
    private final Set<String> verwijderdeItems = ConcurrentHashMap.newKeySet();
    private static final List<String> STATUSSEN = List.of("Aangemaakt", "In behandeling", "Goedgekeurd", "Verzonden");

    /** Instance-qualified bron, bijvoorbeeld "/systeem-a/instantie-1". */
    private final String source;

    /** Lijst met registers waarvoor dit bronsysteem events publiceert. */
    private final List<String> registers;

    public ProducerController(
            KafkaTemplate<String, NotificatieEvent> kafkaTemplate,
            @Value("${notificaties.systeem:systeem-a}") String systeem,
            @Value("${notificaties.instantie:instantie-1}") String instantie,
            @Value("${notificaties.registers:register-1,register-2,register-3}") List<String> registers) {
        this.kafkaTemplate = kafkaTemplate;
        this.source = "/systeem-" + systeem + "/" + instantie;
        this.registers = registers;
    }

    @PostMapping("/trigger/{itemId}")
    public ResponseEntity<String> triggerWijziging(@PathVariable String itemId) {
        verwijderdeItems.remove(itemId);

        // De producer bepaalt zelf de nieuwe staat in zijn eigen domein
        String nieuweStatus = STATUSSEN.get(ThreadLocalRandom.current().nextInt(STATUSSEN.size()));
        BigDecimal bedrag = BigDecimal.valueOf(ThreadLocalRandom.current().nextInt(1000, 99999), 2);

        database.put(itemId, new ItemResponse(itemId, bedrag, nieuweStatus, Instant.now().toString(), null));

        // Eén lichtgewicht notificatie per register-topic; key = object-id zorgt dat
        // alle events voor hetzelfde object in dezelfde partitie (en dus op volgorde) landen.
        for (String register : registers) {
            NotificatieEvent cloudEvent = NotificatieEvent.dataChanged(source, itemId);
            kafkaTemplate.send("notificaties." + register, itemId, cloudEvent);
            System.out.println("[Producer] Wijzigings-CloudEvent verstuurd naar notificaties." + register
                    + " (id=" + cloudEvent.id() + ", subject=" + itemId + ", status=" + nieuweStatus + ")");
        }

        return ResponseEntity.ok("Wijziging geregistreerd voor item " + itemId + " (nieuwe status: " + nieuweStatus + ")\n");
    }

    @DeleteMapping("/trigger/{itemId}")
    public ResponseEntity<String> triggerVerwijdering(@PathVariable String itemId) {
        database.remove(itemId);
        verwijderdeItems.add(itemId);

        for (String register : registers) {
            NotificatieEvent cloudEvent = NotificatieEvent.itemVerwijderd(source, itemId);
            kafkaTemplate.send("notificaties." + register, itemId, cloudEvent);
            System.out.println("[Producer] Verwijder-CloudEvent verstuurd naar notificaties." + register
                    + " (id=" + cloudEvent.id() + ", subject=" + itemId + ")");
        }

        return ResponseEntity.ok("CloudEvents (verwijderd) gepubliceerd voor item " + itemId + "\n");
    }

    @GetMapping("/api/data/{itemId}")
    public ResponseEntity<ItemResponse> getActueleData(@PathVariable String itemId) {
        if (verwijderdeItems.contains(itemId)) {
            return ResponseEntity.status(HttpStatus.GONE)
                    .body(new ItemResponse(itemId, null, "VERWIJDERD", null, "Item is definitief verwijderd"));
        }

        ItemResponse data = database.get(itemId);
        if (data == null) {
            return ResponseEntity.status(HttpStatus.NOT_FOUND)
                    .body(new ItemResponse(itemId, null, "ONBEKEND", null, "Geen actuele data gevonden voor item " + itemId));
        }

        return ResponseEntity.ok(data);
    }
}
