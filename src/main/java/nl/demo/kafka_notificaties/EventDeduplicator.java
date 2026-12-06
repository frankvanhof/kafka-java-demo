package nl.demo.kafka_notificaties;

import org.springframework.stereotype.Component;

import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Beperkte in-memory deduplicatie op CloudEvent-id.
 * Meerdere bronsystemen publiceren for-elkaar events en Kafka levert minstens één keer
 * (at-least-once): dezelfde notificatie kan dus meermaals binnenkomen. Alleen het
 * eerste exemplaar van een event-id wordt verwerkt.
 *
 * De set is begrensd op {@link #MAX_GROOTTE} events; bij capaciteit worden de oudste
 * entries verwijderd (FIFO), zodat het geheugengebruik bounded blijft zonder extra dependency.
 */
@Component
public class EventDeduplicator {

    static final int MAX_GROOTTE = 10_000;

    // insertion-ordered map: eerste entry = oudste entry
    private final LinkedHashMap<String, Boolean> gezien = new LinkedHashMap<>(256, 0.75f, false);

    /**
     * @return true als dit event-id voor het eerst is gezien (verwerken),
     *         false als het een duplicaat is (overslaan)
     */
    public synchronized boolean eersteKeer(String eventId) {
        if (gezien.putIfAbsent(eventId, Boolean.TRUE) != null) {
            return false; // duplicaat
        }
        if (gezien.size() > MAX_GROOTTE) {
            // Verwijder de oudste 10% entries om headroom te maken
            var iterator = gezien.keySet().iterator();
            int teVerwijderen = MAX_GROOTTE / 10;
            while (teVerwijderen > 0 && iterator.hasNext()) {
                iterator.next();
                iterator.remove();
                teVerwijderen--;
            }
        }
        return true;
    }

    public synchronized int size() {
        return gezien.size();
    }
}