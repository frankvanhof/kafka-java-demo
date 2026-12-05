package nl.demo.kafka_notificaties;

import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

@Component
@Profile("consumer")
public class NotificatieConsumer {

    private final RestClient restClient = RestClient.create("http://localhost:8081");

    @KafkaListener(topics = "notificaties", groupId = "demo-consumer-group")
    public void verwerkNotificatie(NotificatieEvent event) {
        System.out.println("\n[CloudEvent Ontvangen] id=" + event.id()
                + " | type=" + event.type()
                + " | subject=" + event.subject()
                + " | time=" + event.time());

        if ("nl.demo.notificaties.item.verwijderd.v1".equals(event.type())) {
            System.out.println("[Verwijdering] Item " + event.subject()
                    + " is verwijderd; lokale kopie opgeruimd (geen GET-call).\n");
            return;
        }

        try {
            String actueleData = restClient.get()
                    .uri(event.data().resourcePath())
                    .retrieve()
                    .body(String.class);

            System.out.println("[API Refresh] Opgehaald via " + event.data().resourcePath()
                    + ": " + actueleData + "\n");
        } catch (HttpClientErrorException.NotFound | HttpClientErrorException.Gone e) {
            System.out.println("[API Refresh] Item " + event.subject()
                    + " bestaat niet meer (" + e.getStatusCode()
                    + "); verwerking overgeslagen.\n");
        }
    }
}