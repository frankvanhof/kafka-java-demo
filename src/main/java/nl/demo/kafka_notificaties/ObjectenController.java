package nl.demo.kafka_notificaties;

import tools.jackson.databind.JsonNode;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.http.HttpStatus;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.server.ResponseStatusException;

import java.util.Collection;

/**
 * Serveert de lokale staat van dit register uit de {@link ObjectenStore}.
 */
@RestController
@RequestMapping("/api/objecten")
@Profile("registerapp")
public class ObjectenController {

    private final ObjectenStore store;

    public ObjectenController(ObjectenStore store) {
        this.store = store;
    }

    @GetMapping
    public Collection<JsonNode> alleObjecten() {
        return store.findAll();
    }

    @GetMapping("/{id}")
    public JsonNode object(@PathVariable String id) {
        return store.find(id)
                .orElseThrow(() -> new ResponseStatusException(HttpStatus.NOT_FOUND,
                        "Geen object " + id + " in de lokale staat van dit register"));
    }
}