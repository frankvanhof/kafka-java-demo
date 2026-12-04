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
    public record NotificatieData(String itemId, String resourcePath) {}

    public static NotificatieEvent dataChanged(String itemId) {
        return new NotificatieEvent(
                "1.0",
                UUID.randomUUID().toString(),
                "/nl/demo/kafka-notificaties/producer",
                "nl.demo.notificaties.item.gewijzigd.v1",
                itemId,
                Instant.now(),
                "application/json",
                new NotificatieData(itemId, "/api/data/" + itemId)
        );
    }

    public static NotificatieEvent itemVerwijderd(String itemId) {
        return new NotificatieEvent(
                "1.0",
                UUID.randomUUID().toString(),
                "/nl/demo/kafka-notificaties/producer",
                "nl.demo.notificaties.item.verwijderd.v1",
                itemId,
                Instant.now(),
                "application/json",
                new NotificatieData(itemId, null)
        );
    }
}
