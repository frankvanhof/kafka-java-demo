package nl.demo.kafka_notificaties;

import java.time.Instant;
import java.util.UUID;

public record NotificatieEvent(
        String specversion,
        String id,
        String source,
        String type,
        String subject,
        Instant time,
        String datacontenttype,
        NotificatieData data
) {
    public static final String TYPE_GEWIJZIGD = "nl.demo.notificaties.item.gewijzigd.v1";
    public static final String TYPE_VERWIJDERD = "nl.demo.notificaties.item.verwijderd.v1";

    /**
     * Lichtgewicht payload: alleen de identifier van het object en het relatieve
     * REST-pad waarmee een registerapp de actuele staat kan ophalen.
     */
    public record NotificatieData(String id, String resourcePath) {}

    /**
     * @param source instance-qualified URI-reference, bijvoorbeeld "/systeem-a/instantie-1",
     *               zodat een registerapp bij meerdere bronsystemen weet vandaar waar
     *               het object vandaan komt.
     */
    public static NotificatieEvent dataChanged(String source, String itemId) {
        return new NotificatieEvent(
                "1.0",
                UUID.randomUUID().toString(),
                source,
                TYPE_GEWIJZIGD,
                itemId,
                Instant.now(),
                "application/json",
                new NotificatieData(itemId, "/api/data/" + itemId)
        );
    }

    public static NotificatieEvent itemVerwijderd(String source, String itemId) {
        return new NotificatieEvent(
                "1.0",
                UUID.randomUUID().toString(),
                source,
                TYPE_VERWIJDERD,
                itemId,
                Instant.now(),
                "application/json",
                new NotificatieData(itemId, null)
        );
    }
}
