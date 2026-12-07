# Kafka Event-Driven Notificatie & API Refresh Demo

Deze demonstratie laat het **Event Notification-patroon** zien met **Apache Kafka (KRaft)**, **CloudEvents v1.0**, **AsyncAPI 3.0** en **Spring Boot 4.2 (Java 21)**.

In plaats van zware business-objecten over de event-bus te sturen, publiceert het bronsysteem een lichtgewicht, gestandaardiseerd CloudEvent op Kafka:
* Bij een **aanmaak of wijziging** (`nl.demo.notificaties.item.gewijzigd.v1`) bepaalt het bronsysteem zelf de nieuwe domeinstaat (`bedrag`, `status`, `bijgewerktOp`) en haalt elke registerapp die actuele, geautoriseerde staat synchroon op via het meegegeven REST-pad (`resourcePath`).
* Bij een **definitieve verwijdering** (`nl.demo.notificaties.item.verwijderd.v1`) ruimt de registerapp zijn lokale staat direct op zonder onnodige `GET`-call, terwijl de REST API van het bronsysteem bij verlate inhaal-calls netjes `HTTP 410 Gone` teruggeeft.

## Eén codebase, twee rollen (profielen)

Dezelfde jar draait als **twee verschillende rollen**, aangestuurd via Spring-profielen:

| Rol | Profiel | Instanties | Taak |
| :--- | :--- | :--- | :--- |
| **Bronsysteem** | `producer` | poort `8081` | Beheert de domeindata, ontvangt triggers en publiceert CloudEvents naar elk geconfigureerd register-topic |
| **Registerapp** | `registerapp` | poort `8082`, `8083`, … (willekeurig veel) | Luistert naar het topic van **één eigen register**, ververst de lokale staat (`ObjectenStore`) per event en serveert die via `/api/objecten` |

Elke registerapp-instantie is volledig geconfigureerd via platte eigenschappen:
* `register.naam` — naam van het register; bepaalt ook de consumer group (`registerapp-{naam}`)
* `register.topic` — eigen Kafka-topic, conventie `notificaties.{register.naam}`
* `register.base-url` — REST-basis-URL van het bronsysteem

Het bronsysteem publiceert per geconfigureerde registerlijst (`notificaties.registers`) één notificatie **per register-topic**, zodat elk register onafhankelijk consumeert met een eigen consumer group. Meerdere bronsysteem-instanties kunnen tegelijk draaien; hun `source` is instance-qualified (`/{systeem}/{instantie}`, bijv. `/systeem-a/instantie-1`).

---

## Architectuur & Flow

```mermaid
sequenceDiagram
    actor G as Trigger
    participant P as Bronsysteem (producer) :8081
    participant K as Kafka Broker :9092
    participant R1 as Registerapp register-1 :8082
    participant R2 as Registerapp register-2 :8083

    Note over G,R2: Scenario A — Aanmaak of wijziging (POST)
    G->>P: POST /trigger/{itemId}
    P->>K: notificaties.register-1 + notificaties.register-2:<br/>CloudEvent item.gewijzigd.v1, data: {itemId, resourcePath}
    P-->>G: 200 OK
    par Onafhankelijke consumptie
        K-->>R1: Consumeert (group registerapp-register-1)
        R1->>P: GET {resourcePath} (met retry)
        P-->>R1: 200 OK (of 404/410 bij race)
    and
        K-->>R2: Consumeert (group registerapp-register-2)
        R2->>P: GET {resourcePath} (met retry)
        P-->>R2: 200 OK (of 404/410 bij race)
    end

    Note over G,R2: Scenario B — Definitieve verwijdering (DELETE)
    G->>P: DELETE /trigger/{itemId}
    P->>K: CloudEvent item.verwijderd.v1<br/>data: {itemId, resourcePath: null}
    P-->>G: 200 OK
    par Onafhankelijke opruiming
        K-->>R1: Consumeert event → ruimt lokale staat op (geen GET)
    and
        K-->>R2: Consumeert event → ruimt lokale staat op (geen GET)
    end

    Note over K: Redpanda Console :8080 —<br/>topics, events & consumer lag
```

### Waarom dit patroon?
* **Ontkoppeling:** Het bronsysteem beheert als enige de waarheid van het domeinobject en publiceert per register-topic zonder de afnemers zelf aan te sturen.
* **Per-register isolatie:** Elk register heeft een eigen topic én consumer group; één traag register vertraagt de andere niet en kan onafhankelijk (her)starten of achterlopen.
* **Lichtgewicht berichten:** Alleen de CloudEvent-metadata en het relatieve `resourcePath` gaan over Kafka; gevoelige of omvangrijke domeindata blijft achter de REST API.
* **Altijd actuele data:** Als een registerapp tijdelijk offline is geweest en berichten inhaalt, haalt hij via de `GET`-call altijd de *laatste* stand op in plaats van verouderde tussenstanden te verwerken.
* **Idempotente consumptie:** De `EventDeduplicator` slaat duplicaten op basis van CloudEvent-`id` over (bounded in-memory set, max 10.000 events) — relevant bij at-least-once levering en meerdere bronsystemen.
* **Eenduidige verwijder-afhandeling:** Door onderscheid te maken tussen `404 Not Found` (nooit bestaan) en `410 Gone` (definitief verwijderd), voorkomt de registerapp oneindige retries bij race conditions.
* **Beveiliging & Autorisatie:** Toegangscontrole op de volledige dataset blijft centraal geregeld op de REST API van het bronsysteem (voorbereid op OAuth2 / Keycloak).

---

## Gebruikte Standaarden

### 1. CloudEvents v1.0 (Event-envelop)
Om te voorkomen dat elk koppelvlak zijn eigen JSON-formaat verzint voor event-metadata, volgt het Kafka-bericht de **CloudEvents v1.0 specificatie** (Structured Content Mode) van de Cloud Native Computing Foundation (CNCF). CloudEvents maakt een strikt onderscheid tussen de **envelop** (routering en context) en de **data** (de domeinspecifieke payload).

#### Voorbeeld 1: Wijziging (`item.gewijzigd.v1`)
```json
{
  "specversion": "1.0",
  "id": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "source": "/systeem-a/instantie-1",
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
  "source": "/systeem-a/instantie-1",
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

### 2. AsyncAPI 3.0 (Event-driven contract)
Waar **OpenAPI (Swagger)** het contract vastlegt voor synchrone REST API's, is **AsyncAPI** de open standaard om event-driven architecturen machine-leesbaar te beschrijven.

In `src/main/resources/asyncapi/asyncapi.yaml` zijn vastgelegd:
* **Servers:** De Kafka-broker (`localhost:9092`) en het gebruikte protocol (`kafka`).
* **Channels & Bindings:** Het Kafka-topicpatroon (`notificaties.{register}`), partitie-aantallen en de betekenis van de message-key.
* **Operations (`send` / `receive`):** Welke operaties publiceren (`publishItemGewijzigd`, `publishItemVerwijderd`) en welke consumeren (`consumeNotificaties`).
* **Components & Schemas:** De exacte JSON Schema's (`CloudEventBase`, `ItemGewijzigdPayload`, `ItemVerwijderdPayload`), inclusief voorbeelden voor validatie en documentatiegeneratie in AsyncAPI Studio.

---

## Tech Stack & Poorten

| Component | Technologie | Poort | Rol |
| :--- | :--- | :--- | :--- |
| **Message Broker** | Apache Kafka (KRaft mode, zonder Zookeeper) | `9092` (host) / `29092` (intern) | Event-distributie op register-topics (`notificaties.{register}`) |
| **Monitoring UI** | Redpanda Console | `8080` | Inzicht in topics, CloudEvents en consumer lag |
| **Bronsysteem (Producer & API)** | Spring Boot 4.2 / Java 21 (`profile=producer`) | `8081` | Ontvangt triggers (`POST`/`DELETE`), stuurt CloudEvents en levert REST data (`200`/`404`/`410`) |
| **Registerapp (Consumer & Store)** | Spring Boot 4.2 / Java 21 (`profile=registerapp`) | `8082`, `8083`, … | Luistert op eigen register-topic (`@KafkaListener`), ververst `ObjectenStore` via REST `GET` en ontsluit `/api/objecten` |

---

## Projectstructuur

```text
kafka-java-demo/
├── docker
│   └── compose.yaml
├── HELP.md
├── mvnw
├── mvnw.cmd
├── pom.xml
├── README.md
└── src
    ├── main
    │   ├── java
    │   │   └── nl
    │   │       └── demo
    │   │           └── kafka_notificaties
    │   │               ├── EventDeduplicator.java
    │   │               ├── KafkaNotificatiesApplication.java
    │   │               ├── NotificatieEvent.java
    │   │               ├── ObjectenController.java
    │   │               ├── ObjectenStore.java
    │   │               ├── ProducerController.java
    │   │               └── RegisterappConsumer.java
    │   └── resources
    │       ├── application.properties
    │       ├── asyncapi
    │       │   └── asyncapi.yaml
    │       ├── static
    │       └── templates
    └── test
        ├── java
        │   └── nl
        │       └── demo
        │           └── kafka_notificaties
        │               └── KafkaNotificatiesApplicationTests.java
        └── resources
            ├── check-state.sh
            ├── start-kafka.sh
            ├── start-producer.sh
            ├── start-registerapp.sh
            └── trigger-event.sh
```

### Belangrijkste klassen & scripts
* **`ProducerController.java`:** Ontvangt `POST`/`DELETE`-triggers op `/trigger/{itemId}`, werkt de bronstaat bij, publiceert CloudEvents naar alle geconfigureerde register-topics en serveert `/api/data/{itemId}`.
* **`NotificatieEvent.java`:** Datamodel en serialisatie voor het CloudEvent-berichtformaat.
* **`RegisterappConsumer.java`:** Luistert op het eigen register-topic, haalt bij wijzigingen de actuele staat op via de REST API van het bronsysteem (met retry) en verwijdert items bij een verwijder-event.
* **`EventDeduplicator.java`:** Bewaakt idempotentie door reeds verwerkte CloudEvent-ID's over te slaan (bounded in-memory set, max 10.000 events).
* **`ObjectenStore.java` & `ObjectenController.java`:** Lokale opslag per registerapp-instantie en REST-endpoint (`/api/objecten`) om de gesynchroniseerde registerstaat te raadplegen.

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

### 3. Bronsysteem (`producer`) starten (Terminal 1)
```bash
./src/test/resources/start-producer.sh
```

### 4. Registerapp-instantie(s) starten (Terminal 2 & evt. Terminal 3)
Start één of meerdere registerapp-instanties (elk met een eigen registernaam en poort):
```bash
./src/test/resources/start-registerapp.sh register-1 8082
```
Optioneel in een extra terminal voor een tweede onafhankelijk register:
```bash
./src/test/resources/start-registerapp.sh register-2 8083
```

### 5. Wijzigingen en verwijderingen triggeren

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

### 6. Status en synchronisatie controleren

**Overzicht van bronstaat en registerapps opvragen:**
```bash
./src/test/resources/check-state.sh
```

**Lokale staat van een registerapp rechtstreeks opvragen:**
```bash
curl -s http://localhost:8082/api/objecten | jq
```

**Controle van HTTP `410 Gone` op de bron-API na verwijdering:**
```bash
curl -i http://localhost:8081/api/data/303
```

### Verwacht resultaat
1. **Bij een wijziging (`POST`):**
   * Redpanda Console toont het CloudEvent `nl.demo.notificaties.item.gewijzigd.v1` met key `303` op elk register-topic.
   * Elke `RegisterappConsumer` logt het CloudEvent, controleert deduplicatie via `EventDeduplicator`, haalt via `GET /api/data/303` de actuele `ItemResponse` op en slaat deze op in zijn eigen `ObjectenStore` (opvraagbaar via `GET /api/objecten`).
2. **Bij een verwijdering (`DELETE`):**
   * Redpanda Console toont het CloudEvent `nl.demo.notificaties.item.verwijderd.v1` met `resourcePath: null`.
   * Elke registerapp slaat de `GET`-call over en verwijdert item `303` direct uit zijn lokale `ObjectenStore`.
   * Een handmatige `GET /api/data/303` op het bronsysteem geeft `HTTP/1.1 410 Gone` terug.

---

## Retry Mechanisme

De `RegisterappConsumer`-klasse bevat een retry-mechanisme om tijdelijke fouten (netwerkproblemen en `5xx`-serverfouten) op te vangen. Dit is geïmplementeerd met `RetryTemplate` en `ExponentialBackOffPolicy` (tot maximaal 3 pogingen met een oplopende wachttijd vanaf 500 ms). Definitieve `4xx`-statussen (`404 Not Found` en `410 Gone`) worden niet opnieuw geprobeerd, maar direct netjes afgehandeld.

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
````[cite: 6]