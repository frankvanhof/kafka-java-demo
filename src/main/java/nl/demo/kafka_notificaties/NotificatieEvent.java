package nl.demo.kafka_notificaties;

public record NotificatieEvent(String eventType, String itemId) {}