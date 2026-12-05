# Kafka Event-Driven Notificatie & API Refresh Demo

Deze demonstratie laat het **Event Notification-patroon** zien met **Apache Kafka (KRaft)**, **CloudEvents v1.0**, **AsyncAPI 3.0** en **Spring Boot 4.2 (Java 21)**.

In plaats van zware business-objecten over de event-bus te sturen, publiceert de bronapplicatie een lichtgewicht, gestandaardiseerd CloudEvent op Kafka:
* Bij een **aanmaak of wijziging** (`nl.demo.notificaties.item.gewijzigd.v1`) bepaalt de bronapplicatie zelf de nieuwe domeinstaat (`bedrag`, `status`, `bijgewerktOp`) en haalt de ontvangende applicatie die actuele, geautoriseerde staat synchroon op via het meegegeven REST-pad (`resourcePath`).
* Bij een **definitieve verwijdering** (`nl.demo.notificaties.item.verwijderd.v1`) ruimt de consumer zijn lokale staat direct op zonder onnodige `GET`-call, terwijl de API bij verlate inhaal-calls netjes `HTTP 410 Gone` teruggeeft.

---

## Architectuur & Flow

```mermaid
sequenceDiagram
    actor G as Trigger
    participant P as Producer & REST API :8081
    participant K as Kafka Broker :9092
    participant C as Consumer :8082

    Note over G,C: Scenario A — Aanmaak of wijziging (POST)
    G->>P: POST /trigger/{itemId}
    P->>K: CloudEvent item.gewijzigd.v1<br/>data: {itemId, resourcePath}
    P-->>G: 200 OK
    K-->>C: Consumeert event
    C->>P: GET {resourcePath} (met retry)
    P-->>C: 200 OK (of 404/410 bij race)

    Note over G,C: Scenario B — Definitieve verwijdering (DELETE)
    G->>P: DELETE /trigger/{itemId}
    P->>K: CloudEvent item.verwijderd.v1<br/>data: {itemId, resourcePath: null}
    P-->>G: 200 OK
    K-->>C: Consumeert event
    C->>C: Ruimt lokaal op (geen GET)

    Note over K: Redpanda Console :8080 —<br/>topics, events & consumer lag
```

### Waarom dit patroon?
* **Ontkoppeling:** De Producer beheert als enige de waarheid van het domeinobject en hoeft niet te weten welke afnemers geïnteresseerd zijn in een wijziging of verwijdering.
* **Lichtgewicht berichten:** Alleen de CloudEvent-metadata en het relatieve `resourcePath` gaan over Kafka; gevoelige of omvangrijke domeindata blijft achter de REST API.
* **Altijd actuele data:** Als een consumer tijdelijk offline is geweest en berichten inhaalt, haalt hij via de `GET`-call altijd de *laatste* stand op in plaats van verouderde tussenstanden te verwerken.
* **Eenduidige verwijder-afhandeling:** Door onderscheid te maken tussen `404 Not Found` (nooit bestaan) en `410 Gone` (definitief verwijderd), voorkomt de consumer oneindige retries bij race conditions.
* **Beveiliging & Autorisatie:** Toegangscontrole op de volledige dataset blijft centraal geregeld op het REST-endpoint (voorbereid op OAuth2 / Keycloak).

---

## Gebruikte Standaarden

### 1. CloudEvents v1.0 (Event-envelop)
Om te voorkomen dat elk koppelvlak zijn eigen JSON-formaat verzint voor event-metadata, volgt het Kafka-bericht de **CloudEvents v1.0 specificatie** (Structured Content Mode) van de Cloud Native Computing Foundation (CNCF). CloudEvents maakt een strikt onderscheid tussen de **envelop** (routering en context) en de **data** (de domeinspecifieke payload).

#### Voorbeeld 1: Wijziging (`item.gewijzigd.v1`)
```json
{
  "specversion": "1.0",
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "source": "/nl/demo/kafka-notificaties/producer",
  "type": "nl.demo.notificaties.item.gewijzigd.v1",
  "subject": "303",
  "time": "2026-12-04T19:05:12.345678Z",
  "datacontenttype": "application/json",
  "data": {
    "itemId": "303",
    "resourcePath": "/api/data/303"
  }
}
```

#### Voorbeeld 2: Verwijdering (`item.verwijderd.v1`)
```json
{
  "specversion": "1.0",
  "id": "9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d",
  "source": "/nl/demo/kafka-notificaties/producer",
  "type": "nl.demo.notificaties.item.verwijderd.v1",
  "subject": "303",
  "time": "2026-12-04T19:10:00.123456Z",
  "datacontenttype": "application/json",
  "data": {
    "itemId": "303",
    "resourcePath": null
  }
}
```

* **`specversion`, `id`, `source`, `type`:** De verplichte kernattributen van CloudEvents v1.0. De UUID in `id` gecombineerd met `source` maakt het voor consumers mogelijk om dubbele berichten te herkennen (*idempotency*).
* **`subject`:** Bevat de identifier van het domeinobject (`303`) en wordt tevens gebruikt als **Kafka message key**, zodat alle events voor hetzelfde item altijd in volgorde binnen dezelfde partitie belanden.
* **`data.resourcePath`:** Geeft de consumer het exacte relatieve pad voor de REST-callback bij wijzigingen, en is `null` bij verwijderingen.

### 2. AsyncAPI 3.1.0 (Event-driven contract)
Waar **OpenAPI (Swagger)** het contract vastlegt voor synchrone REST API's, is **AsyncAPI** de open standaard om event-driven architecturen machine-leesbaar te beschrijven.

In `src/main/resources/asyncapi/asyncapi.yaml` zijn vastgelegd:
* **Servers:** De Kafka-broker (`localhost:9092`) en het gebruikte protocol (`kafka`).
* **Channels & Bindings:** Het Kafka-topic `notificaties`, partitie-aantallen en de betekenis van de message-key.
* **Operations (`send` / `receive`):** Welke operaties publiceren (`publishItemGewijzigd`, `publishItemVerwijderd`) en welke consumeren (`consumeNotificaties`).
* **Components & Schemas:** De exacte JSON Schema's (`CloudEventBase`, `ItemGewijzigdPayload`, `ItemVerwijderdPayload`), inclusief voorbeelden voor validatie en documentatiegeneratie in AsyncAPI Studio.

---

## Tech Stack & Poorten

| Component | Technologie | Poort | Rol |
| :--- | :--- | :--- | :--- |
| **Message Broker** | Apache Kafka (KRaft mode, zonder Zookeeper) | `9092` (host) / `29092` (intern) | Event-distributie op topic `notificaties` |
| **Monitoring UI** | Redpanda Console | `8080` | Inzicht in topics, CloudEvents en consumer lag |
| **Producer & API** | Spring Boot 4.2 / Java 21 (`profile=producer`) | `8081` | Ontvangt triggers (`POST`/`DELETE`), stuurt CloudEvents en levert REST data (`200`/`404`/`410`) |
| **Consumer** | Spring Boot 4.2 / Java 21 (`profile=consumer`) | `8082` | Luistert op Kafka (`@KafkaListener`), voert REST `GET` refresh uit met retry of ruimt verwijderde items op |

---

## Projectstructuur

```text
kafka-java-demo/
├── docker/
│   └── compose.yaml                                      # Kafka (KRaft) + Redpanda Console containers
├── HELP.md
├── mvnw
├── mvnw.cmd
├── pom.xml                                               # Maven configuratie (Spring Boot 4.2, Spring Kafka)
├── README.md                                             # Deze documentatie
└── src/
    ├── main/
    │   ├── java/nl/demo/kafka_notificaties/
    │   │   ├── KafkaNotificatiesApplication.java         # Spring Boot startpunt (@EnableKafka)
    │   │   ├── NotificatieConsumer.java                  # @KafkaListener + RestClient + RetryTemplate
    │   │   ├── NotificatieEvent.java                     # Java Record voor CloudEvents v1.0 envelop
    │   │   └── ProducerController.java                   # REST endpoints (/trigger en /api/data)
    │   └── resources/
    │       ├── application.properties                    # Bootstrap servers & Jackson JSON serializers
    │       ├── asyncapi
    │       │   └── asyncapi.yaml                         # AsyncAPI 3.0 contract voor het Kafka-kanaal
    │       ├── static
    │       └── templates
    └── test/
        ├── java
        │   └── nl
        │       └── demo
        │           └── kafka_notificaties
        │               └── KafkaNotificatiesApplicationTests.java
        └── resources
            ├── start-consumer.sh                         # Start de Consumer op poort 8082
            ├── start-kafka.sh                            # Start Podman socket, Kafka & Redpanda Console
            ├── start-producer.sh                         # Start de Producer + REST API op poort 8081
            └── trigger-event.sh                          # Stuurt een test-POST (wijziging) of DELETE (verwijdering)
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

### 5. Wijzigingen en verwijderingen triggeren (Terminal 3)

**Standaard wijziging (`itemId=101`):**
```bash
./src/test/resources/trigger-event.sh
```

**Specifieke wijziging (`POST` voor `itemId=303`):**
```bash
./src/test/resources/trigger-event.sh 303
```

**Definitieve verwijdering (`DELETE` voor `itemId=303`):**
```bash
./src/test/resources/trigger-event.sh delete 303
```

**Controle van HTTP `410 Gone` op de REST API na verwijdering:**
```bash
curl -i http://localhost:8081/api/data/303
```

### Verwacht resultaat
1. **Bij een wijziging (`POST`):**
   * Redpanda Console toont het CloudEvent `nl.demo.notificaties.item.gewijzigd.v1` met key `303`.
   * De Consumer logt het CloudEvent en haalt via `GET /api/data/303` de door de Producer gegenereerde `ItemResponse` op:
     ```text
     [CloudEvent Ontvangen] id=f47ac10b-58cc-4372-a567-0e02b2c3d479 | type=nl.demo.notificaties.item.gewijzigd.v1 | subject=303 | time=2026-12-04T19:05:12.345678Z
     [API Refresh] Opgehaald via /api/data/303: {"itemId":"303","bedrag":412.80,"status":"Goedgekeurd","bijgewerktOp":"2026-12-04T19:05:12.340112Z","melding":null}
     ```
2. **Bij een verwijdering (`DELETE`):**
   * Redpanda Console toont het CloudEvent `nl.demo.notificaties.item.verwijderd.v1` met `resourcePath: null`.
   * De Consumer slaat de `GET`-call over en ruimt lokaal op:
     ```text
     [CloudEvent Ontvangen] id=9b1deb4d-3b7d-4bad-9bdd-2b0d7b3dcb6d | type=nl.demo.notificaties.item.verwijderd.v1 | subject=303 | time=2026-12-04T19:10:00.123456Z
     [Verwijdering] Item 303 is verwijderd; lokale kopie opgeruimd (geen GET-call).
     ```
   * Een handmatige `GET /api/data/303` geeft `HTTP/1.1 410 Gone` terug met `{"itemId":"303","bedrag":null,"status":"VERWIJDERD","bijgewerktOp":null,"melding":"Item is definitief verwijderd"}`.

---

## Retry Mechanisme

De `NotificatieConsumer`-klasse bevat een retry-mechanisme om tijdelijke fouten (netwerkproblemen en `5xx`-serverfouten) op te vangen. Dit is geïmplementeerd met `RetryTemplate` en `ExponentialBackOffPolicy` (tot maximaal 3 pogingen met een oplopende wachttijd vanaf 500 ms). Definitieve `4xx`-statussen (`404 Not Found` en `410 Gone`) worden niet opnieuw geprobeerd, maar direct netjes afgehandeld.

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
* **Spring for Apache Kafka Reference:** Documentatie voor `KafkaTemplate`, `@KafkaListener` en JSON-serialisatie — [https://docs.spring.io/spring-kafka/reference/](https://docs.spring.io/spring-kafka/reference/)
* **NLGov REST API Design Rules (ADR):** Nederlandse overheidsstandaard voor resource-georiënteerde REST API's — [https://gitdocumentatie.logius.nl/publicatie/api/adr/](https://gitdocumentatie.logius.nl/publicatie/api/adr/)
* **RFC 9110 (HTTP Semantics — Status 410 Gone):** Specificatie voor definitief verwijderde resources — [https://www.rfc-editor.org/rfc/rfc9110#section-15.5.11](https://www.rfc-editor.org/rfc/rfc9110#section-15.5.11)
````[cite: 8]