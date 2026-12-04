# Kafka Event-Driven Notificatie & API Refresh Demo

Deze demonstratie laat het **Event-Carried State / Notification-patroon** zien met **Apache Kafka (KRaft)** en **Spring Boot 4.2 (Java 21)**.

In plaats van zware business-objecten over de event-bus te sturen, publiceert de bronapplicatie een lichtgewicht notificatie-event op Kafka (`DATA_CHANGED`). De ontvangende applicatie gebruikt dit signaal als trigger om de actuele, geautoriseerde staat synchroon op te halen via een REST API-aanroep.

---

## Architectuur & Flow

```mermaid
sequenceDiagram
    autonumber
    actor Gebruiker as Trigger (curl / Client)
    participant Producer as Producer & REST API<br/>(Spring Boot :8081)
    participant Kafka as Apache Kafka Broker<br/>(Topic: notificaties :9092)
    participant Consumer as Consumer Service<br/>(Spring Boot :8082)
    participant UI as Redpanda Console<br/>(Web UI :8080)

    Gebruiker->>Producer: POST /trigger/{itemId}/{status}
    activate Producer
    Producer->>Producer: Slaat actuele status op in geheugen
    Producer-->>Kafka: Publiceert NotificatieEvent (JSON)<br/>{eventType: "DATA_CHANGED", itemId}
    Producer-->>Gebruiker: 200 OK
    deactivate Producer

    Kafka-->>Consumer: Consumeert NotificatieEvent<br/>(groupId: demo-consumer-group)
    activate Consumer
    Consumer->>Producer: GET /api/data/{itemId}
    activate Producer
    Producer-->>Consumer: JSON payload {bedrag, status}
    deactivate Producer
    Consumer->>Consumer: Verwerkt actuele data
    deactivate Consumer

    UI--)Kafka: Inspecteert topics, berichten & consumer lag
```

### Waarom dit patroon?
* **Ontkoppeling:** De Producer hoeft niet te weten welke afnemers geïnteresseerd zijn in een wijziging.
* **Lichtgewicht berichten:** Alleen de `itemId` en het `eventType` gaan over Kafka; gevoelige of omvangrijke domeindata blijft achter de API.
* **Altijd actuele data:** Als een consumer tijdelijk offline is geweest en berichten inhaalt, haalt hij via de `GET`-call altijd de *laatste* stand op in plaats van verouderde tussenstanden te verwerken.
* **Beveiliging & Autorisatie:** Toegangscontrole op de volledige dataset blijft centraal geregeld op het REST-endpoint.

---

## Tech Stack & Poorten

| Component | Technologie | Poort | Rol |
| :--- | :--- | :--- | :--- |
| **Message Broker** | Apache Kafka (KRaft mode, zonder Zookeeper) | `9092` (host) / `29092` (intern) | Event-distributie op topic `notificaties` |
| **Monitoring UI** | Redpanda Console | `8080` | Inzicht in topics, JSON-payloads en consumer lag |
| **Producer & API** | Spring Boot 4.2 / Java 21 (`profile=producer`) | `8081` | Ontvangt triggers, stuurt Kafka-events en levert REST data |
| **Consumer** | Spring Boot 4.2 / Java 21 (`profile=consumer`) | `8082` | Luistert op Kafka en voert REST `GET` refresh uit |

---

## Projectstructuur

```text
kafka-java-demo/
├── compose.yaml                                          # Kafka (KRaft) + Redpanda Console containers
├── pom.xml                                               # Maven configuratie (Spring Boot 4.2, Spring Kafka)
├── README.md                                             # Deze documentatie
└── src/
    ├── main/
    │   ├── java/nl/demo/kafka_notificaties/
    │   │   ├── KafkaNotificatiesApplication.java         # Spring Boot startpunt (@EnableKafka)
    │   │   ├── NotificatieEvent.java                     # Java Record voor het lichtgewicht Kafka-event
    │   │   ├── ProducerController.java                   # REST endpoints (/trigger en /api/data)
    │   │   └── NotificatieConsumer.java                  # KafkaMessageListenerContainer + RestClient
    │   └── resources/
    │       └── application.properties                    # Bootstrap servers & Jackson JSON serializers
    └── test/
        └── resources/
            ├── start-kafka.sh                            # Start Podman socket, Kafka & Redpanda Console
            ├── start-producer.sh                         # Start de Producer + REST API op poort 8081
            ├── start-consumer.sh                         # Start de Consumer op poort 8082
            └── trigger-event.sh                          # Stuurt een test-POST naar de Producer
```

---

## Aan de slag

### 1. Vereisten
* **Java 21** & Maven Wrapper (`./mvnw`)
* **Podman** + `podman compose` (met actieve user-socket)

### 2. Kafka & Redpanda Console starten
Start de containers op de achtergrond:
```bash
./src/test/resources/start-kafka.sh
```
Open daarna [http://localhost:8080](http://localhost:8080) in je browser om de Redpanda Console te bekijken.

### 3. Producer & REST API starten (Terminal 1)
```bash
./src/test/resources/start-producer.sh
```

### 4. Consumer starten (Terminal 2)
```bash
./src/test/resources/start-consumer.sh
```

### 5. Een wijziging triggeren (Terminal 3)
Gebruik het hulpscript om een statuswijziging te simuleren (standaard `itemId=101`, `status=Goedgekeurd`):
```bash
./src/test/resources/trigger-event.sh
```
Of geef een eigen `itemId` en `status` mee:
```bash
./src/test/resources/trigger-event.sh 202 Verzonden
```

### Verwacht resultaat
1. **Terminal 3 (`trigger-event.sh`):** Geeft `HTTP/1.1 200` terug met de bevestiging dat het event is gepubliceerd.
2. **Redpanda Console (`:8080`):** Onder **Topics → notificaties** verschijnt het JSON-bericht `{"eventType":"DATA_CHANGED","itemId":"202"}` en onder **Consumer Groups** blijft de *Lag* van `demo-consumer-group` op `0`.
3. **Terminal 2 (`start-consumer.sh`):** Logt het ontvangen Kafka-event gevolgd door de opgehaalde API-data:
   ```text
   [Kafka Event] Notificatie ontvangen: NotificatieEvent[eventType=DATA_CHANGED, itemId=202]
   [API Refresh] Actuele data opgehaald: {"bedrag":499.95,"status":"Verzonden"}
   ```

---

## Omgeving stoppen

Stop de Spring Boot applicaties met `Ctrl+C` in hun terminals en sluit de Kafka-containers af met:
```bash
podman compose down
```# Kafka Event-Driven Notificatie & API Refresh Demo

Deze demonstratie laat het **Event-Carried State / Notification-patroon** zien met **Apache Kafka (KRaft)** en **Spring Boot 4.2 (Java 21)**.

In plaats van zware business-objecten over de event-bus te sturen, publiceert de bronapplicatie een lichtgewicht notificatie-event op Kafka (`DATA_CHANGED`). De ontvangende applicatie gebruikt dit signaal als trigger om de actuele, geautoriseerde staat synchroon op te halen via een REST API-aanroep.

---

## Architectuur & Flow

```mermaid
sequenceDiagram
    autonumber
    actor Gebruiker as Trigger (curl / Client)
    participant Producer as Producer & REST API<br/>(Spring Boot :8081)
    participant Kafka as Apache Kafka Broker<br/>(Topic: notificaties :9092)
    participant Consumer as Consumer Service<br/>(Spring Boot :8082)
    participant UI as Redpanda Console<br/>(Web UI :8080)

    Gebruiker->>Producer: POST /trigger/{itemId}/{status}
    activate Producer
    Producer->>Producer: Slaat actuele status op in geheugen
    Producer-->>Kafka: Publiceert NotificatieEvent (JSON)<br/>{eventType: "DATA_CHANGED", itemId}
    Producer-->>Gebruiker: 200 OK
    deactivate Producer

    Kafka-->>Consumer: Consumeert NotificatieEvent<br/>(groupId: demo-consumer-group)
    activate Consumer
    Consumer->>Producer: GET /api/data/{itemId}
    activate Producer
    Producer-->>Consumer: JSON payload {bedrag, status}
    deactivate Producer
    Consumer->>Consumer: Verwerkt actuele data
    deactivate Consumer

    UI--)Kafka: Inspecteert topics, berichten & consumer lag
```

### Waarom dit patroon?
* **Ontkoppeling:** De Producer hoeft niet te weten welke afnemers geïnteresseerd zijn in een wijziging.
* **Lichtgewicht berichten:** Alleen de `itemId` en het `eventType` gaan over Kafka; gevoelige of omvangrijke domeindata blijft achter de API.
* **Altijd actuele data:** Als een consumer tijdelijk offline is geweest en berichten inhaalt, haalt hij via de `GET`-call altijd de *laatste* stand op in plaats van verouderde tussenstanden te verwerken.
* **Beveiliging & Autorisatie:** Toegangscontrole op de volledige dataset blijft centraal geregeld op het REST-endpoint.

---

## Tech Stack & Poorten

| Component | Technologie | Poort | Rol |
| :--- | :--- | :--- | :--- |
| **Message Broker** | Apache Kafka (KRaft mode, zonder Zookeeper) | `9092` (host) / `29092` (intern) | Event-distributie op topic `notificaties` |
| **Monitoring UI** | Redpanda Console | `8080` | Inzicht in topics, JSON-payloads en consumer lag |
| **Producer & API** | Spring Boot 4.2 / Java 21 (`profile=producer`) | `8081` | Ontvangt triggers, stuurt Kafka-events en levert REST data |
| **Consumer** | Spring Boot 4.2 / Java 21 (`profile=consumer`) | `8082` | Luistert op Kafka en voert REST `GET` refresh uit |

---

## Projectstructuur

```text
kafka-java-demo/
├── compose.yaml                                          # Kafka (KRaft) + Redpanda Console containers
├── pom.xml                                               # Maven configuratie (Spring Boot 4.2, Spring Kafka)
├── README.md                                             # Deze documentatie
└── src/
    ├── main/
    │   ├── java/nl/demo/kafka_notificaties/
    │   │   ├── KafkaNotificatiesApplication.java         # Spring Boot startpunt (@EnableKafka)
    │   │   ├── NotificatieEvent.java                     # Java Record voor het lichtgewicht Kafka-event
    │   │   ├── ProducerController.java                   # REST endpoints (/trigger en /api/data)
    │   │   └── NotificatieConsumer.java                  # KafkaMessageListenerContainer + RestClient
    │   └── resources/
    │       └── application.properties                    # Bootstrap servers & Jackson JSON serializers
    └── test/
        └── resources/
            ├── start-kafka.sh                            # Start Podman socket, Kafka & Redpanda Console
            ├── start-producer.sh                         # Start de Producer + REST API op poort 8081
            ├── start-consumer.sh                         # Start de Consumer op poort 8082
            └── trigger-event.sh                          # Stuurt een test-POST naar de Producer
```

---

## Aan de slag

### 1. Vereisten
* **Java 21** & Maven Wrapper (`./mvnw`)
* **Podman** + `podman compose` (met actieve user-socket)

### 2. Kafka & Redpanda Console starten
Start de containers op de achtergrond:
```bash
./src/test/resources/start-kafka.sh
```
Open daarna [http://localhost:8080](http://localhost:8080) in je browser om de Redpanda Console te bekijken.

### 3. Producer & REST API starten (Terminal 1)
```bash
./src/test/resources/start-producer.sh
```

### 4. Consumer starten (Terminal 2)
```bash
./src/test/resources/start-consumer.sh
```

### 5. Een wijziging triggeren (Terminal 3)
Gebruik het hulpscript om een statuswijziging te simuleren (standaard `itemId=101`, `status=Goedgekeurd`):
```bash
./src/test/resources/trigger-event.sh
```
Of geef een eigen `itemId` en `status` mee:
```bash
./src/test/resources/trigger-event.sh 202 Verzonden
```

### Verwacht resultaat
1. **Terminal 3 (`trigger-event.sh`):** Geeft `HTTP/1.1 200` terug met de bevestiging dat het event is gepubliceerd.
2. **Redpanda Console (`:8080`):** Onder **Topics → notificaties** verschijnt het JSON-bericht `{"eventType":"DATA_CHANGED","itemId":"202"}` en onder **Consumer Groups** blijft de *Lag* van `demo-consumer-group` op `0`.
3. **Terminal 2 (`start-consumer.sh`):** Logt het ontvangen Kafka-event gevolgd door de opgehaalde API-data:
   ```text
   [Kafka Event] Notificatie ontvangen: NotificatieEvent[eventType=DATA_CHANGED, itemId=202]
   [API Refresh] Actuele data opgehaald: {"bedrag":499.95,"status":"Verzonden"}
   ```

---

## Omgeving stoppen

Stop de Spring Boot applicaties met `Ctrl+C` in hun terminals en sluit de Kafka-containers af met:
```bash
podman compose down
```