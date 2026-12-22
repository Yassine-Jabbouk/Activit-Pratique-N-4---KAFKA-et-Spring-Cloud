# Activité Pratique N°4 — Kafka et Spring Cloud Stream

**Compte rendu** — Réalisé par : Yassine Jabbouk

## 1. Objectif

L'objectif de cette activité est de mettre en œuvre un traitement de flux d'événements en temps réel avec **Apache Kafka** et **Spring Cloud Stream** :

1. Démarrer un broker Kafka avec Docker et le tester avec les outils console.
2. Créer un **producteur** Kafka via un contrôleur REST (`StreamBridge`).
3. Créer un **consommateur** Kafka (`Consumer`).
4. Créer un **fournisseur** d'événements périodiques (`Supplier`).
5. Créer un service d'analyse de données en temps réel avec **Kafka Streams** (`Function<KStream, KStream>`).
6. Créer une **application web** qui affiche les résultats de l'analyse en temps réel (Server-Sent Events + Smoothie Charts).

## 2. Technologies utilisées

| Technologie | Version |
|---|---|
| Java | 21 |
| Spring Boot | 4.2.0 |
| Spring Cloud | 2026.0.0 |
| Spring Cloud Stream (binders Kafka et Kafka Streams) | gérée par Spring Cloud |
| Apache Kafka (image `confluentinc/cp-kafka`) | 7.3.0 |
| Zookeeper (image `confluentinc/cp-zookeeper`) | 7.3.0 |
| Docker Compose | — |
| Smoothie Charts (JavaScript) | 1.34.0 |

## 3. Architecture

```
                 GET /publish?name=..&topic=..
                              │
                     PageEventController
                        (StreamBridge)
                              │
                              ▼
                           ┌──────┐         pageEventConsumer
                           │  T2  │ ──────▶ (affichage console)
                           └──────┘

  pageEventSupplier        ┌──────┐         kStreamFunction          ┌──────┐
  (1 événement / 200 ms) ─▶│  T3  │ ──────▶ (Kafka Streams :      ──▶│  T4  │
                           └──────┘          comptage par page,      └──────┘
                                             fenêtre de 5 s)
                                                    │
                                                    ▼
                                              count-store
                                                    │
                                     GET /analytics (SSE, chaque seconde)
                                                    │
                                                    ▼
                                      index.html (Smoothie Charts)
```

| Topic | Rôle |
|---|---|
| `T2` | Événements publiés par le contrôleur REST et lus par le consommateur |
| `T3` | Événements générés automatiquement par le `Supplier` |
| `T4` | Résultat de l'analyse Kafka Streams (page → nombre de visites) |

## 4. Structure du projet

```
├── compose.yml                          # Zookeeper + broker Kafka
├── pom.xml
└── src/main
    ├── java/net/yassine/kafkaspringcloudstream
    │   ├── KafkaSpringCloudStreamApplication.java
    │   ├── events/PageEvent.java            # l'événement (record)
    │   ├── handlers/PageEventHandler.java   # Consumer, Supplier, Function Kafka Streams
    │   └── controllers/PageEventController.java  # /publish et /analytics
    └── resources
        ├── application.properties
        └── static/index.html                # graphique temps réel
```

## 5. Réalisation

### 5.1 Démarrage de Kafka avec Docker

Le fichier `compose.yml` démarre deux conteneurs : `bdcc-zookeeper` et `bdcc-kafka-broker` (port `9092` exposé).

```bash
docker compose up -d
docker ps
```

Test du broker avec les outils console (dans deux terminaux) :

```bash
# Consommateur
docker exec --interactive --tty bdcc-kafka-broker kafka-console-consumer --bootstrap-server broker:9092 --topic T1

# Producteur
docker exec --interactive --tty bdcc-kafka-broker kafka-console-producer --bootstrap-server broker:9092 --topic T1
```

### 5.2 L'événement `PageEvent`

L'événement représente la visite d'une page par un utilisateur. Il est défini sous forme de **record** Java :

```java
public record PageEvent(String name, String user, Date date, long duration) { }
```

### 5.3 Producteur REST avec `StreamBridge`

Le contrôleur `PageEventController` expose un endpoint qui publie un événement dans le topic passé en paramètre :

```java
@GetMapping("/publish")
public PageEvent send(String name, String topic){
    PageEvent event = new PageEvent(name, Math.random()>0.5?"U1":"U2", new Date(), 10+new Random().nextInt(1000));
    streamBridge.send(topic, event);
    return event;
}
```

Test : `http://localhost:8080/publish?name=P1&topic=T2`

### 5.4 Consommateur (`Consumer`)

Le bean `pageEventConsumer` est abonné au topic `T2` et affiche chaque événement reçu dans la console :

```java
@Bean
public Consumer<PageEvent> pageEventConsumer(){
    return (input)->{
        System.out.println("************");
        System.out.println(input.toString());
        System.out.println("************");
    };
}
```

### 5.5 Fournisseur (`Supplier`)

Le bean `pageEventSupplier` génère un événement aléatoire (page `P1` ou `P2`, utilisateur `U1` ou `U2`) toutes les **200 ms** et l'envoie dans le topic `T3` :

```java
@Bean
public Supplier<PageEvent> pageEventSupplier(){
    return ()-> new PageEvent(
            Math.random()>0.5?"P1":"P2",
            Math.random()>0.5?"U1":"U2",
            new Date(),
            10+new Random().nextInt(10000));
}
```

### 5.6 Analyse en temps réel avec Kafka Streams

Le bean `kStreamFunction` lit le flux `T3`, compte le nombre de visites **par page** sur une **fenêtre de 5 secondes**, enregistre le résultat dans le store `count-store` et le publie dans `T4` :

```java
@Bean
public Function<KStream<String, PageEvent>, KStream<String, Long>> kStreamFunction(){
    return (stream)->
            stream
                .map((k,v)->new KeyValue<>(v.name(), 0L))
                .groupByKey(Grouped.with(Serdes.String(), Serdes.Long()))
                .windowedBy(TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5)))
                .count(Materialized.as("count-store"))
                .toStream()
                .map((k,v)->new KeyValue<>(k.key(), v));
}
```

| Étape | Rôle |
|---|---|
| `map` | La clé devient le nom de la page |
| `groupByKey` | Regroupement des événements par page |
| `windowedBy` | Fenêtre temporelle de 5 secondes |
| `count` | Comptage, matérialisé dans le store `count-store` |
| `toStream` + `map` | Retour à un flux `(page, compteur)` envoyé vers `T4` |

Lecture du résultat dans `T4` :

```bash
docker exec --interactive --tty bdcc-kafka-broker kafka-console-consumer --bootstrap-server broker:9092 --topic T4 --property print.key=true --property print.value=true --property key.deserializer=org.apache.kafka.common.serialization.StringDeserializer --property value.deserializer=org.apache.kafka.common.serialization.LongDeserializer
```

### 5.7 Configuration (`application.properties`)

```properties
spring.application.name=kafka-spring-cloud-stream
server.port=8080
spring.cloud.function.definition=pageEventConsumer;pageEventSupplier;kStreamFunction
spring.cloud.stream.bindings.pageEventConsumer-in-0.destination=T2
spring.cloud.stream.bindings.pageEventSupplier-out-0.destination=T3
spring.cloud.stream.bindings.pageEventSupplier-out-0.producer.poller.fixed-delay=200
spring.cloud.stream.bindings.kStreamFunction-in-0.destination=T3
spring.cloud.stream.bindings.kStreamFunction-out-0.destination=T4
spring.cloud.stream.kafka.streams.binder.configuration.commit.interval.ms=1000
```

- `spring.cloud.function.definition` : liste des fonctions à activer.
- `*-in-0` / `*-out-0` : association entre chaque fonction et ses topics.
- `poller.fixed-delay=200` : le `Supplier` est appelé toutes les 200 ms.
- `commit.interval.ms=1000` : Kafka Streams publie ses résultats chaque seconde (30 s par défaut).

### 5.8 Application web d'analyse en temps réel

L'endpoint `/analytics` interroge le store `count-store` chaque seconde grâce à `InteractiveQueryService` et envoie le résultat au navigateur sous forme de flux **Server-Sent Events** :

```java
@GetMapping(path = "/analytics", produces = MediaType.TEXT_EVENT_STREAM_VALUE)
public Flux<Map<String, Long>> analytics(){
    return Flux.interval(Duration.ofSeconds(1))
            .map(sequence->{
                Map<String,Long> stringLongMap = new HashMap<>();
                ReadOnlyWindowStore<String, Long> windowStore =
                        interactiveQueryService.getQueryableStore("count-store", QueryableStoreTypes.windowStore());
                Instant now = Instant.now();
                Instant from = now.minusMillis(5000);
                KeyValueIterator<Windowed<String>, Long> fetchAll = windowStore.fetchAll(from, now);
                while (fetchAll.hasNext()){
                    KeyValue<Windowed<String>, Long> next = fetchAll.next();
                    stringLongMap.put(next.key.key(), next.value);
                }
                return stringLongMap;
            });
}
```

La page `index.html` s'abonne à ce flux avec `EventSource` et trace une courbe par page (`P1` en vert, `P2` en rouge) avec **Smoothie Charts**.

## 6. Exécution et tests

1. Démarrer Kafka :
   ```bash
   docker compose up -d
   ```
2. Lancer l'application :
   ```bash
   ./mvnw spring-boot:run
   ```
3. Tester :

| Test | Comment |
|---|---|
| Producteur REST + consommateur | Ouvrir `http://localhost:8080/publish?name=P1&topic=T2` : l'événement s'affiche dans la console de l'application |
| Supplier | Lire le topic `T3` avec `kafka-console-consumer` : un événement JSON toutes les 200 ms |
| Kafka Streams | Lire le topic `T4` (commande de la section 5.6) : compteurs par page |
| Flux d'analyse | Ouvrir `http://localhost:8080/analytics` : une map `{"P1":..,"P2":..}` chaque seconde |
| Graphique temps réel | Ouvrir `http://localhost:8080/index.html` |

### Captures d'écran

Les sorties console ci-dessous sont les sorties réelles, mises en image. Captures réalisées avec un broker `apache/kafka:4.1.0`.

**Graphique temps réel** (`/index.html`) : nombre de visites de `P1` (vert) et `P2` (rouge) par fenêtre de 5 s

![Graphique temps réel](screenshots/graphique.png)

**Flux d'analyse** (`/analytics`) : une map par seconde

![Flux SSE analytics](screenshots/analytics.png)

**Producteur REST** (`/publish?name=P1&topic=T2`)

![Réponse de publish](screenshots/publish.png)

**Consommateur** : événements du topic `T2` affichés dans la console de l'application

![Console du consommateur](screenshots/consommateur.png)

**Supplier** : événements du topic `T3`, un toutes les 200 ms environ

![Topic T3](screenshots/topic-t3.png)

**Kafka Streams** : compteurs par page dans le topic `T4`

![Topic T4](screenshots/topic-t4.png)

## 7. Difficultés rencontrées

- **`TimeWindows.of(...)` introuvable** : cette méthode a été supprimée dans les versions récentes de Kafka Streams. Elle est remplacée par `TimeWindows.ofSizeWithNoGrace(Duration.ofSeconds(5))`.
- **Erreur Maven dans IntelliJ** (`No implementation for ArtifactHandlerManager was bound`) : incompatibilité entre la version de Maven et celle d'IntelliJ, qui empêchait la synchronisation du projet et donc la création d'un `record`.
- **Aucun résultat dans `T4`** : Kafka Streams ne publie ses résultats qu'à chaque *commit* (30 s par défaut), d'où l'ajout de `commit.interval.ms=1000`.

## 8. Conclusion

Cette activité a permis de mettre en pratique les trois modèles de programmation fonctionnelle de Spring Cloud Stream (`Supplier`, `Consumer`, `Function`) ainsi que l'API Kafka Streams pour l'agrégation de données par fenêtres temporelles. Les résultats de l'analyse sont exposés en temps réel grâce aux *state stores* interrogeables et aux Server-Sent Events, puis visualisés dans une page web.
