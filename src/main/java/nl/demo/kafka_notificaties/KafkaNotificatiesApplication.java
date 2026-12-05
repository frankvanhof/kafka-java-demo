package nl.demo.kafka_notificaties;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@EnableKafka
@SpringBootApplication
public class KafkaNotificatiesApplication {
    public static void main(String[] args) {
        SpringApplication.run(KafkaNotificatiesApplication.class, args);
        
    }
}