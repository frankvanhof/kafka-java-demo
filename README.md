# Kafka Event-Driven Notificatie & API Refresh Demo

Deze demonstratie laat het **Event-Carried State / Notification-patroon** zien met **Apache Kafka (KRaft)**, **CloudEvents v1.0**, **AsyncAPI 3.0** en **Spring Boot 4.2 (Java 21)**.

In plaats van zware business-objecten over de event-bus te sturen, publiceert de bronapplicatie een lichtgewicht, gestandaardiseerd CloudEvent op Kafka (`nl.demo.notificaties.data-changed.v1`). De ontvangende applicatie gebruikt dit signaal als trigger om de actuele, geautoriseerde staat synchroon op te halen via het REST-pad uit de notificatie (`resourcePath`).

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
    Producer-->>Kafka: Publiceert CloudEvent v1.0 (key = itemId)<br/>{type: "...data-changed.v1", subject: itemId, data: {resourcePath}}
    Producer-->>Gebruiker: 200 OK
    deactivate Producer

    Kafka-->>Consumer: Consumeert CloudEvent<br/>(groupId: demo-consumer-group)
    activate Consumer
    Consumer->>Producer: GET {event.data.resourcePath}
    activate Producer
    Producer-->>Consumer: JSON payload {itemId, bedrag, status}
    deactivate Producer
    Consumer->>Consumer: Verwerkt actuele data
    deactivate Consumer

    UI--)Kafka: Inspecteert topics, CloudEvents & consumer lag
```

### Waarom dit patroon?
* **Ontkoppeling:** De Producer hoeft niet te weten welke afnemers geïnteresseerd zijn in een wijziging.
* **Lichtgewicht berichten:** Alleen de CloudEvent-metadata en het relatieve `resourcePath` gaan over Kafka; gevoelige of omvangrijke domeindata blijft achter de REST API.
* **Altijd actuele data:** Als een consumer tijdelijk offline is geweest en berichten inhaalt, haalt hij via de `GET`-call altijd de *laatste* stand op in plaats van verouderde tussenstanden te verwerken.
* **Beveiliging & Autorisatie:** Toegangscontrole op de volledige dataset blijft centraal geregeld op het REST-endpoint (voorbereid op OAuth2 / Keycloak).

---

## Gebruikte Standaarden

### 1. CloudEvents v1.0 (Event-envelop)
Om te voorkomen dat elk koppelvlak zijn eigen JSON-formaat verzint voor event-metadata, volgt het Kafka-bericht de **CloudEvents v1.0 specificatie** (Structured Content Mode) van de Cloud Native Computing Foundation (CNCF). CloudEvents maakt een strikt onderscheid tussen de **envelop** (routering en context) en de **data** (de domeinspecifieke payload).

Voorbeeld van het gepubliceerde bericht op het topic `notificaties`:

```json
{
  "specversion": "1.0",
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "source": "/nl/demo/kafka-notificaties/producer",
  "type": "nl.demo.notificaties.data-changed.v1",
  "subject": "303",
  "time": "2026-12-04T19:05:12.345678Z",
  "datacontenttype": "application/json",
  "data": {
    "itemId": "303",
    "resourcePath": "/api/data/303"
  }
}
```

* **`specversion`, `id`, `source`, `type`:** De verplichte kernattributen van CloudEvents v1.0. De UUID in `id` gecombineerd met `source` maakt het voor consumers mogelijk om dubbele berichten te herkennen (*idempotency*).
* **`subject`:** Bevat de identifier van het gewijzigde object (`303`) en wordt tevens gebruikt als **Kafka message key**, zodat events voor hetzelfde item altijd in volgorde binnen dezelfde partitie belanden.
* **`data.resourcePath`:** Geeft de consumer het exacte relatieve pad voor de REST-callback, zodat de consumer geen URL-structuren hoeft te hardcoden.

### 2. AsyncAPI 3.0 (Event-driven contract)
Waar **OpenAPI (Swagger)** het contract vastlegt voor synchrone REST API's, is **AsyncAPI** de open standaard om event-driven architecturen machine-leesbaar te beschrijven.

In `src/main/resources/asyncapi/asyncapi.yaml` zijn vastgelegd:
* **Servers:** De Kafka-broker (`localhost:9092`) en het gebruikte protocol (`kafka`).
* **Channels & Bindings:** Het Kafka-topic `notificaties`, partitie-aantallen en de betekenis van de message-key.
* **Operations (`send` / `receive`):** Welke applicatierol publiceert en welke consumeert.
* **Components & Schemas:** Het exacte JSON Schema van de CloudEvent-envelop en de geneste `NotificatieData`-payload, inclusief concrete voorbeelden voor validatie en documentatiegeneratie in AsyncAPI Studio.

---

## Tech Stack & Poorten

| Component | Technologie | Poort | Rol |
| :--- | :--- | :--- | :--- |
| **Message Broker** | Apache Kafka (KRaft mode, zonder Zookeeper) | `9092` (host) / `29092` (intern) | Event-distributie op topic `notificaties` |
| **Monitoring UI** | Redpanda Console | `8080` | Inzicht in topics, CloudEvents en consumer lag |
| **Producer & API** | Spring Boot 4.2 / Java 21 (`profile=producer`) | `8081` | Ontvangt triggers, stuurt CloudEvents en levert REST data |
| **Consumer** | Spring Boot 4.2 / Java 21 (`profile=consumer`) | `8082` | Luistert op Kafka en voert REST `GET` refresh uit |

---

## Projectstructuur

```text
kafka-java-demo/
├── docker/
│   └── compose.yaml                                      # Kafka (KRaft) + Redpanda Console containers
├── pom.xml                                               # Maven configuratie (Spring Boot 4.2, Spring Kafka)
├── README.md                                             # Deze documentatie
└── src/
    ├── main/
    │   ├── java/nl/demo/kafka_notificaties/
    │   │   ├── KafkaNotificatiesApplication.java         # Spring Boot startpunt (@EnableKafka)
    │   │   ├── NotificatieConsumer.java                  # KafkaMessageListenerContainer + RestClient
    │   │   ├── NotificatieEvent.java                     # Java Record voor CloudEvents v1.0 envelop
    │   │   └── ProducerController.java                   # REST endpoints (/trigger en /api/data)
    │   └── resources/
    │       ├── application.properties                    # Bootstrap servers & Jackson JSON serializers
    │       └── asyncapi/
    │           └── asyncapi.yaml                         # AsyncAPI 3.0 contract voor het Kafka-kanaal
    └── test/
        └── resources/
            ├── start-consumer.sh                         # Start de Consumer op poort 8082
            ├── start-kafka.sh                            # Start Podman socket, Kafka & Redpanda Console
            ├── start-producer.sh                         # Start de Producer + REST API op poort 8081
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
./src/test/resources/trigger-event.sh 303 Goedgekeurd
```

### Verwacht resultaat
1. **Terminal 3 (`trigger-event.sh`):** Geeft `HTTP/1.1 200` terug met de bevestiging en het gegenereerde CloudEvent `id`.
2. **Redpanda Console (`:8080`):** Onder **Topics → notificaties** verschijnt de volledige CloudEvent v1.0 JSON-payload met key `303` en onder **Consumer Groups** blijft de *Lag* van `demo-consumer-group` op `0`.
3. **Terminal 2 (`start-consumer.sh`):** Logt de CloudEvent-metadata gevolgd door de opgehaalde API-data:
   ```text
   [CloudEvent Ontvangen] id=f47ac10b-58cc-4372-a567-0e02b2c3d479 | type=nl.demo.notificaties.data-changed.v1 | subject=303 | time=2026-12-04T19:05:12.345678Z
   [API Refresh] Opgehaald via /api/data/303: {"itemId":"303","bedrag":499.95,"status":"Goedgekeurd"}
   ```

---

## Omgeving stoppen

Stop de Spring Boot applicaties met `Ctrl+C` in hun terminals en sluit de Kafka-containers af met:
```bash
podman compose -f docker/compose.yaml down
```

---

## Bronvermelding & Referenties

* **CloudEvents v1.0 Specification (CNCF):** Officiële standaard voor event-enveloppen en metadata — [https://cloudevents.io/](https://cloudevents.io/) / [CloudEvents v1.0 Spec](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/spec.md)
* **CloudEvents JSON Event Format:** Specificatie voor Structured Content Mode over JSON — [JSON Format Spec](https://github.com/cloudevents/spec/blob/v1.0.2/cloudevents/formats/json-format.md)
* **AsyncAPI 3.0 Specification:** Standaard voor het beschrijven van event-driven en message-based API's — [https://www.asyncapi.com/docs/reference/specification/v3.0.0](https://www.asyncapi.com/docs/reference/specification/v3.0.0)
* **AsyncAPI Kafka Bindings:** Specificatie voor Kafka-topics, keys en partitie-configuratie in AsyncAPI — [AsyncAPI Kafka Bindings](https://github.com/asyncapi/bindings/tree/master/kafka)
* **Spring for Apache Kafka Reference:** Documentatie voor `KafkaTemplate`, `KafkaMessageListenerContainer` en JSON-serialisatie — [https://docs.spring.io/spring-kafka/reference/](https://docs.spring.io/spring-kafka/reference/)
* **NLGov REST API Design Rules (ADR):** Nederlandse overheidsstandaard voor resource-georiënteerde REST API's — [https://gitdocumentatie.logius.nl/publicatie/api/adr/](https://gitdocumentatie.logius.nl/publicatie/api/adr/)