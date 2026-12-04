package nl.demo.kafka_notificaties;

import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.boot.context.event.ApplicationReadyEvent;
import org.springframework.context.annotation.Profile;
import org.springframework.context.event.EventListener;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.listener.KafkaMessageListenerContainer;
import org.springframework.kafka.listener.MessageListener;
import org.springframework.kafka.support.serializer.JacksonJsonDeserializer;
import org.springframework.stereotype.Component;
import org.springframework.web.client.HttpClientErrorException;
import org.springframework.web.client.RestClient;

import java.util.Map;

@Component
@Profile("consumer")
public class NotificatieConsumer {

    private final RestClient restClient = RestClient.create("http://localhost:8081");

    @EventListener(ApplicationReadyEvent.class)
    public void startKafkaListener() {
        JacksonJsonDeserializer<NotificatieEvent> deserializer =
                new JacksonJsonDeserializer<>(NotificatieEvent.class, false);
        deserializer.addTrustedPackages("*");

        var consumerFactory = new DefaultKafkaConsumerFactory<>(
                Map.of(
                        ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, "localhost:9092",
                        ConsumerConfig.GROUP_ID_CONFIG, "demo-consumer-group",
                        ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest"
                ),
                new StringDeserializer(),
                deserializer
        );

        ContainerProperties containerProps = new ContainerProperties("notificaties");
        containerProps.setMessageListener((MessageListener<String, NotificatieEvent>) record -> {
            NotificatieEvent event = record.value();
            System.out.println("\n[CloudEvent Ontvangen] id=" + event.id()
                    + " | type=" + event.type()
                    + " | subject=" + event.subject()
                    + " | time=" + event.time());

            if ("nl.demo.notificaties.item.verwijderd.v1".equals(event.type())) {
                System.out.println("[Verwijdering] Item " + event.subject() + " is verwijderd; lokale kopie opgeruimd (geen GET-call).\n");
                return;
            }

            try {
                String actueleData = restClient.get()
                        .uri(event.data().resourcePath())
                        .retrieve()
                        .body(String.class);

                System.out.println("[API Refresh] Opgehaald via " + event.data().resourcePath() + ": " + actueleData + "\n");
            } catch (HttpClientErrorException.NotFound | HttpClientErrorException.Gone e) {
                System.out.println("[API Refresh] Item " + event.subject() + " bestaat niet meer (" + e.getStatusCode() + "); verwerking overgeslagen.\n");
            }
        });

        var container = new KafkaMessageListenerContainer<>(consumerFactory, containerProps);
        container.start();
        System.out.println("[Kafka Consumer] CloudEvents listener gestart op topic 'notificaties'");
    }
}
