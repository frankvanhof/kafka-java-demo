package nl.demo.kafka_notificaties;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Profile;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.retry.backoff.ExponentialBackOffPolicy;
import org.springframework.retry.policy.SimpleRetryPolicy;
import org.springframework.retry.support.RetryTemplate;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.HttpServerErrorException;
import org.springframework.web.client.ResourceAccessException;
import org.springframework.web.client.RestClient;
import tools.jackson.databind.JsonNode;

/**
 * Generieke registerapp: luistert naar het Kafka-topic van één register
 * (configured via {@code register.topic}), ververst de actuele staat per object
 * via een REST-GET op het bronsysteem en serveert die uit de lokale store.
 *
 * Dezelfde codebase wordt per register als losse instantie gedraaid; de rol
 * wordt volledig bepaald door platte configuratie (register.naam, register.topic,
 * register.base-url).
 */
@Component
@Profile("registerapp")
public class RegisterappConsumer {

    private final RestClient restClient;
    private final RetryTemplate retryTemplate;
    private final EventDeduplicator deduplicator;
    private final ObjectenStore store;
    private final String registerNaam;

    public RegisterappConsumer(
            @Value("${register.base-url:http://localhost:8081}") String apiBaseUrl,
            @Value("${register.naam:register-1}") String registerNaam,
            EventDeduplicator deduplicator,
            ObjectenStore store) {
        this.restClient = RestClient.create(apiBaseUrl);
        this.retryTemplate = buildRetryTemplate();
        this.deduplicator = deduplicator;
        this.store = store;
        this.registerNaam = registerNaam;
    }

    /**
     * Eén statische listener: dit proces is ofwel geen registerapp, ofwel exact één
     * (register.topic komt uit de configuratie van deze instantie).
     */
    @KafkaListener(topics = "${register.topic:notificaties.register-1}", groupId = "registerapp-${register.naam:register-1}")
    public void verwerkNotificatie(NotificatieEvent event) {
        System.out.println("\n[" + registerNaam + "] CloudEvent ontvangen | id=" + event.id()
                + " | type=" + event.type()
                + " | subject=" + event.subject()
                + " | source=" + event.source());

        // Dedupe: meerdere bronsystemen × at-least-once levering kan duplicaten geven
        if (!deduplicator.eersteKeer(event.id())) {
            System.out.println("[" + registerNaam + "] Duplicaat event " + event.id() + "; overgeslagen.\n");
            return;
        }

        if (NotificatieEvent.TYPE_VERWIJDERD.equals(event.type())) {
            boolean verwijderd = store.evict(event.data().id());
            System.out.println("[" + registerNaam + "] Object " + event.data().id()
                    + (verwijderd ? " uit lokale staat verwijderd" : " niet aanwezig in lokale staat")
                    + " (geen GET-call).\n");
            return;
        }

        try {
            JsonNode actueleData = retryTemplate.execute(context -> {
                if (context.getRetryCount() > 0) {
                    System.out.println("[" + registerNaam + "] Retry poging " + context.getRetryCount()
                            + " voor object " + event.data().id());
                }
                return restClient.get()
                        .uri(event.data().resourcePath())
                        .retrieve()
                        .body(JsonNode.class);
            });

            store.opslaan(event.data().id(), actueleData);
            System.out.println("[" + registerNaam + "] Object " + event.data().id()
                    + " ververst via " + event.data().resourcePath() + ": " + actueleData + "\n");
        } catch (HttpClientErrorException.NotFound | HttpClientErrorException.Gone e) {
            // 404/410 zijn definitief: object bestaat (nog) niet meer, geen retry
            store.evict(event.data().id());
            System.out.println("[" + registerNaam + "] Object " + event.data().id()
                    + " bestaat niet meer (" + e.getStatusCode()
                    + "); uit lokale staat gehaald.\n");
        } catch (ResourceAccessException e) {
            System.out.println("[" + registerNaam + "] Netwerkfout bij ophalen van object " + event.data().id()
                    + " (" + e.getMessage() + "); alle pogingen mislukt.\n");
        } catch (HttpServerErrorException e) {
            System.out.println("[" + registerNaam + "] API-fout (" + e.getStatusCode()
                    + ") bij ophalen van object " + event.data().id()
                    + "; alle pogingen mislukt.\n");
        }
    }

    /**
     * RetryTemplate dat alleen tijdelijke fouten retryt: netwerkproblemen en
     * 5xx-serverfouten. 4xx-fouten (zoals 404/410) zijn definitief en worden
     * niet opnieuw geprobeerd.
     */
    private static RetryTemplate buildRetryTemplate() {
        SimpleRetryPolicy retryPolicy = new SimpleRetryPolicy(
                3, // max attempts: eerste poging + 2 retries
                java.util.Map.of(
                        ResourceAccessException.class, true,
                        HttpServerErrorException.class, true),
                false);

        ExponentialBackOffPolicy backOffPolicy = new ExponentialBackOffPolicy();
        backOffPolicy.setInitialInterval(500);   // eerste retry na 500 ms
        backOffPolicy.setMultiplier(2.0);        // 500 ms -> 1 s -> 2 s ...
        backOffPolicy.setMaxInterval(5_000);

        RetryTemplate retryTemplate = new RetryTemplate();
        retryTemplate.setRetryPolicy(retryPolicy);
        retryTemplate.setBackOffPolicy(backOffPolicy);
        return retryTemplate;
    }
}
