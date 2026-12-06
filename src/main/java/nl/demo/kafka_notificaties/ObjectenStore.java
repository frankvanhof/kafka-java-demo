package nl.demo.kafka_notificaties;

import tools.jackson.databind.JsonNode;
import org.springframework.stereotype.Component;

import java.util.Collection;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Lokale opslag van de actuele objectstaat voor één registerapp.
 * De state wordt uitsluitend ververst via notificaties + REST-refresh;
 * deze store is de "local replica" die de registerapp zelf serveert.
 */
@Component
public class ObjectenStore {

    private final Map<String, JsonNode> objecten = new ConcurrentHashMap<>();

    public void opslaan(String id, JsonNode object) {
        objecten.put(id, object);
    }

    public Optional<JsonNode> find(String id) {
        return Optional.ofNullable(objecten.get(id));
    }

    public Collection<JsonNode> findAll() {
        return objecten.values();
    }

    /** Verwijdert een object uit de lokale staat; geen fout als het er niet was. */
    public boolean evict(String id) {
        return objecten.remove(id) != null;
    }

    public int size() {
        return objecten.size();
    }
}