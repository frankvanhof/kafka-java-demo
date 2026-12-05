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

@Component
@Profile("consumer")
public class NotificatieConsumer {

    private final RestClient restClient;
    private final RetryTemplate retryTemplate;

    public NotificatieConsumer(@Value("${notificaties.api.base-url:http://localhost:8081}") String apiBaseUrl) {
        this.restClient = RestClient.create(apiBaseUrl);
        this.retryTemplate = buildRetryTemplate();
    }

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
            String actueleData = retryTemplate.execute(context -> {
                if (context.getRetryCount() > 0) {
                    System.out.println("[API Refresh] Retry poging " + context.getRetryCount()
                            + " voor item " + event.subject());
                }
                return restClient.get()
                        .uri(event.data().resourcePath())
                        .retrieve()
                        .body(String.class);
            });

            System.out.println("[API Refresh] Opgehaald via " + event.data().resourcePath()
                    + ": " + actueleData + "\n");
        } catch (HttpClientErrorException.NotFound | HttpClientErrorException.Gone e) {
            System.out.println("[API Refresh] Item " + event.subject()
                    + " bestaat niet meer (" + e.getStatusCode()
                    + "); verwerking overgeslagen.\n");
        } catch (ResourceAccessException e) {
            System.out.println("[API Refresh] Netwerkfout bij ophalen van item " + event.subject()
                    + " (" + e.getMessage() + "); alle pogingen mislukt.\n");
        } catch (HttpServerErrorException e) {
            System.out.println("[API Refresh] API-fout (" + e.getStatusCode()
                    + ") bij ophalen van item " + event.subject()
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