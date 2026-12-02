# Rapport technique : le dîner des philosophes en microservices

**Périmètre :** parties 1, 2, 3.2 (bonus), 4 (tests de panne), 6 (Docker Compose) et 7 (rendu).
**Technologies :** Java 17, Spring Boot 3.3, Apache Kafka 3.8 (mode KRaft), Resilience4j 2.2, Docker Compose.

---

## 1. Architecture

| Service | Rôle | Port |
|---|---|---|
| `philosopher-service` (×5) | boucle *penser → avoir faim → manger*, publie ses événements dans Kafka, appelle le superviseur en REST | 8090–8094 |
| `supervisor-service` | état des 5 fourchettes ; attribution et libération ; injection de pannes | 8081 |
| `monitor-service` | consomme Kafka, reconstruit l'état et l'historique, tableau de bord web | 8080 |
| `kafka` | bus d'événements (topic `philosopher-events`, 3 partitions) | 9092 / 9094 |

Le philosophe `Pi` utilise les fourchettes `Fi` (gauche) et `F(i+1) mod 5` (droite).
Le même code sert pour les trois versions ; la variable `MODE` choisit `INDEPENDENT`, `NAIVE` ou `LOCKED`.

Deux canaux de communication distincts :
- **REST synchrone** philosophe → superviseur : on a besoin d'une réponse immédiate (« ai-je la fourchette ? »). C'est ce canal qui est protégé par Resilience4j.
- **Kafka asynchrone** philosophe → moniteur : le philosophe ne doit pas dépendre du moniteur. Il publie et continue, même si le moniteur est arrêté.

---

## 2. Partie 1 : philosophes gâtés

- Durées de réflexion et de repas aléatoires (1 à 3 s par défaut, réglables dans `.env`).
- À chaque transition, le philosophe publie un événement JSON :

```json
{"philosopherId":"P2","index":2,"type":"EATING","clock":14,"timestamp":1764423000123,
 "mode":"INDEPENDENT","bootId":"a1b2c3d4","detail":"repas #5 fourchettes=[]"}
```

**Horloge logique.** Chaque philosophe tient un compteur incrémenté à chaque événement émis. Les philosophes de la partie 1 n'échangent aucun message. La règle de Lamport « à la réception, prendre max(local, reçu) + 1 » ne s'applique donc jamais, et l'horloge se réduit à ce compteur local. Elle suffit pour :
- **ordonner l'historique** de chaque philosophe (`GET /api/history/P2/ordered`) ;
- **détecter un trou** : recevoir `#7` juste après `#5` signifie que `#6` a été perdu ;
- **détecter un doublon** : recevoir `#5` une deuxième fois. L'événement est alors ignoré, et le repas n'est pas compté deux fois.

Le `bootId` (tiré au hasard à chaque démarrage) permet au moniteur de distinguer un redémarrage du philosophe (l'horloge repart de 1) d'un doublon.

**Choix Kafka.** La clé du message est l'identifiant du philosophe. Kafka place donc tous ses événements dans la même partition, ce qui **garantit leur ordre**. L'ordre *entre* deux philosophes n'est pas garanti (partitions différentes). L'horloge locale ne permet pas non plus de l'établir : c'est une limite assumée.

---

## 3. Partie 2 : superviseur naïf

Conformément au sujet, le superviseur ne fait **aucun contrôle global**. Il attribue une fourchette si elle est libre et accepte sa libération. Le philosophe :
1. interroge le superviseur (`GET /forks/{g}`), puis demande la fourchette gauche (`POST /forks/{g}/take`) ;
2. garde la gauche, puis interroge et demande la droite, en boucle jusqu'à l'obtenir ;
3. mange, puis rend les deux.

### Failles mises en évidence par les tests

| Faille | Test qui la montre | Résultat |
|---|---|---|
| **Interblocage** : chacun tient sa gauche et attend sa droite (attente circulaire) | `DeadlockScenarioTest.naiveSupervisorLeadsToDeadlock` | aucun philosophe ne mange ; P*i* tient F*i* |
| **Aucun contrôle global** : un philosophe peut prendre des fourchettes qui ne sont pas les siennes | `ForkTableTest.naiveSupervisorHasNoGlobalControl` | P0 obtient F0, F3 et F4 |
| **Pas d'atomicité** : « vérifier puis prendre » sans verrou, deux requêtes simultanées obtiennent la même fourchette | `ForkTableConcurrencyTest.naiveSingleForkDoubleGrant` | les deux reçoivent `granted=true` |
| **Famine possible** : rien ne garantit qu'un philosophe finira par manger | (analyse, voir §7) | — |

Les **4 conditions de Coffman** sont réunies : exclusion mutuelle (une fourchette, un détenteur), possession et attente (on garde la gauche en attendant la droite), pas de réquisition (le superviseur ne reprend jamais une fourchette), attente circulaire (P0→P1→…→P4→P0).

Le moniteur signale l'interblocage par un bandeau rouge. Les conditions sont : tous les philosophes ont faim, chacun tient exactement une fourchette, et aucun événement n'arrive depuis 4 s. Le script `demo-interblocage.sh` le provoque en raccourcissant les durées et en allongeant la pause entre les deux fourchettes.

---

## 4. Partie 3.2 : section critique avec verrou

Le philosophe demande **les deux fourchettes en une seule requête** (`POST /forks/pair/take`). Côté superviseur :

```java
lock.lock();
try {
    if (libre(gauche) && libre(droite)) { reserver(gauche); reserver(droite); return true; }
    return false;                 // tout ou rien : on ne garde jamais une seule fourchette
} finally { lock.unlock(); }
```

- **Section critique :** la vérification des deux fourchettes et leur réservation sont exécutées par un seul thread à la fois. Tomcat traite pourtant les requêtes sur plusieurs threads (jusqu'à 50).
- **Plus d'interblocage :** la condition « possession et attente » disparaît, car un philosophe a soit deux fourchettes, soit aucune.
- Le `ReentrantLock` est créé en mode équitable (FIFO). Cela ordonne l'**entrée dans la section critique**, mais ne rend pas l'accès aux fourchettes équitable (voir §7).

Pour rendre la différence visible, une **fenêtre de course** réglable (`raceWindowMs`) est insérée entre « vérifier » et « réserver ». Elle ne change pas la logique : elle élargit seulement l'intervalle où deux threads peuvent se croiser.

---

## 5. Partie 4 : résilience (Resilience4j, TP5)

Chaque appel au superviseur est protégé par l'empilement suivant (de l'extérieur vers l'intérieur) :

```
Retry( CircuitBreaker( TimeLimiter( appel HTTP ) ) )  ──échec final──►  fallback
```

| Mécanisme | Réglage | Effet observé |
|---|---|---|
| TimeLimiter | 2 s | un superviseur qui répond en 3 s est abandonné à 2 s |
| Retry | 3 tentatives, 500 ms d'écart | une panne passagère est absorbée sans que le philosophe s'en rende compte |
| Circuit Breaker | fenêtre de 5 appels, seuil 50 %, 10 s en OPEN, 2 appels en HALF_OPEN | après 5 échecs, plus aucun appel n'est envoyé pendant 10 s |
| Fallback | « fourchette refusée » | le philosophe ne plante pas : il retourne attendre et réessaie |

### Difficultés rencontrées et solutions

1. **Position du fallback.** Dans le TP5, le fallback est déclaré sur `@CircuitBreaker`. Combiné avec `@Retry` (couche externe), le fallback « avale » l'erreur dès la première tentative : le Retry voit un succès et ne réessaie jamais. **Solution :** le fallback est placé sur `@Retry`, la couche la plus externe. Le test `retryThenFallback` vérifie que le superviseur reçoit bien 3 requêtes.
2. **Circuit ouvert et Retry.** Réessayer quand le circuit est OPEN ne sert à rien. `CallNotPermittedException` est donc exclue du Retry et l'on passe directement au fallback.
3. **Timeout ≠ échec.** Si la demande expire alors que le superviseur a quand même accordé la fourchette, celle-ci resterait bloquée pour toujours. **Solution en deux parties :**
   - le fallback marque la fourchette « dans le doute », et le philosophe la libère au tour suivant, quand il ne tient rien ;
   - les prises de fourchette sont **idempotentes** : redemander une fourchette qu'on détient déjà répond « oui ». Un Retry rejoué ne bloque donc pas le philosophe.
4. **TimeLimiter et appels synchrones.** Le TimeLimiter ne fonctionne qu'avec des appels asynchrones. Les appels REST sont donc exécutés dans un `CompletableFuture`.

### Arrêt du moniteur

Le moniteur appartient au groupe de consommateurs Kafka `monitor-service`, et Kafka mémorise sa position de lecture (offsets commités). Arrêté pendant 20 s puis redémarré, il **reprend là où il s'était arrêté** et reçoit tous les événements publiés pendant son absence. Ceux-ci sont comptés comme « rattrapés » et signalés en bleu dans l'historique. L'horloge logique permet de vérifier qu'**aucun n'a été perdu** : le compteur de trous reste à 0.

Le moniteur garde son état en mémoire : après un redémarrage, il ne connaît plus les compteurs d'avant (nombre de repas par exemple). L'option `MONITOR_REPLAY=true` relit tout le topic depuis le début pour reconstruire l'historique complet.

---

## 6. Tests et résultats

### Tests automatisés (`mvn test`)

| Service | Classe de test | Type | Ce qui est vérifié |
|---|---|---|---|
| supervisor | `ForkTableTest` (8 tests) | unitaire | attribution, refus, libération par le seul détenteur, idempotence, tout-ou-rien |
| supervisor | `ForkTableConcurrencyTest` (4) | concurrence | double attribution **sans** verrou ; **jamais** avec verrou (200 essais) ; 5 philosophes × 200 repas |
| supervisor | `DeadlockScenarioTest` (2) | concurrence | interblocage en version naïve ; aucun en version verrou |
| supervisor | `ForkControllerTest` (4) | intégration (Spring + MockMvc) | API REST, erreur 400, injection de panne 503 |
| philosopher | `PhilosopherEngineTest` (7) | unitaire (Mockito) | ordre HUNGRY → EATING → DONE, séquence des appels dans chaque mode, réconciliation après panne |
| philosopher | `SupervisorClientResilienceTest` (4) | résilience (Spring + faux superviseur HTTP) | 3 tentatives puis fallback, timeout à 2 s, cycle CLOSED → OPEN → HALF_OPEN → CLOSED |
| monitor | `MonitorStateTest` (9) | unitaire | trous, doublons, redémarrage, rattrapage, historique ordonné, détection d'interblocage |

**Résultats d'exécution** (`mvn test`, Java 21, Maven 3.9, le 29/11/2026) : **38 tests, 38 réussis, 0 échec**.

| Classe | Résultat |
|---|---|
| `ForkTableTest` | 8/8 réussis |
| `ForkTableConcurrencyTest` | 4/4 réussis ; sans verrou : **20 doubles attributions sur 20 essais** |
| `DeadlockScenarioTest` | 2/2 réussis ; interblocage obtenu à chaque exécution en version naïve |
| `ForkControllerTest` | 4/4 réussis |
| `PhilosopherEngineTest` | 7/7 réussis |
| `SupervisorClientResilienceTest` | 4/4 réussis ; 3 tentatives puis fallback, timeout ≈ 7 s pour 3 tentatives (au lieu de 9 s), CLOSED → OPEN → HALF_OPEN → CLOSED |
| `MonitorStateTest` | 9/9 réussis |

Correction apportée : `SupervisorClientResilienceTest.normalCall` échouait selon l'ordre d'exécution des tests, car le compteur de fallbacks est partagé par tout le contexte Spring. Le test compare désormais le compteur avant et après l'appel.

### Scénarios de démonstration (Docker Compose)

Exécutés avec `docker compose` (Kafka 3.8 KRaft, superviseur, moniteur, 5 philosophes) et les scripts du dossier `scripts/`.

| Scénario | Attendu | Observé |
|---|---|---|
| Partie 1 : 5 philosophes indépendants | plusieurs philosophes en EATING au même moment, 0 trou | 3 philosophes sur 5 en EATING en même temps (P0, P2, P4) ; 46 événements reçus en ~10 s, 0 trou, 0 doublon ; historique de P0 ordonné par horloge 1, 2, 3… |
| Partie 2 : `demo-interblocage.sh` | bandeau rouge, P*i* tient F*i* | interblocage détecté après ~20 s (`deadlockSuspected=true`, bandeau rouge) : F0…F4 détenues par P0…P4, les 5 philosophes HUNGRY, plus aucun repas |
| 3.1 : `demo-verrou.sh` sans verrou | deux `granted=true`, F1 attribuée deux fois | P0 (F0+F1) et P1 (F1+F2) reçoivent tous deux `granted=true` : F1 attribuée deux fois |
| 3.2 : `demo-verrou.sh` avec verrou | un seul `granted=true` | P0 `granted=true`, P1 `granted=false` ; P1 ne garde aucune fourchette (tout ou rien) |
| Superviseur lent (3 s) | logs `[RETRY]` puis `[FALLBACK]`, circuit OPEN après ~5 appels | `[RETRY]` puis `[FALLBACK] … TimeoutException` ; circuit de P0 CLOSED → OPEN, puis OPEN → HALF_OPEN 10 s plus tard ; 23 à 34 fallbacks par philosophe en 27 s, aucun plantage |
| Superviseur arrêté | circuit OPEN, philosophes vivants, fallbacks en hausse | les 5 circuits OPEN, `[FALLBACK] … CallNotPermittedException` (le superviseur n'est plus contacté), fallbacks de 23-34 à 37-73 en 15 s, tous les philosophes répondent sur `/status` |
| Superviseur redémarré | HALF_OPEN après 10 s puis CLOSED, les repas reprennent | P0 : OPEN → HALF_OPEN → CLOSED en ~13 s ; les 5 circuits CLOSED, P1 et P4 de nouveau en EATING |
| Moniteur arrêté 20 s | `caughtUp` > 0 au redémarrage, `gaps` = 0 | au redémarrage : **154 événements rattrapés** (`caughtUp`), `gaps` = 0, `duplicates` = 0 ; l'historique reprend à l'horloge suivant le dernier événement lu |

---

## 7. Limites et analyse

**Ce que les tests vérifient… et ce qu'ils ne prouvent pas.** Les tests de concurrence *montrent* qu'en 200 essais et 1 000 repas, aucune fourchette n'a eu deux détenteurs. C'est une forte présomption, pas une preuve. Garantir l'exclusion mutuelle et l'absence d'interblocage pour *toutes* les exécutions possibles demanderait une vérification formelle (modèle TLA+, model checking…). De même, la famine n'est pas testable par un nombre fini d'exécutions.

**Équité / famine.** La version avec verrou supprime l'interblocage, mais pas la famine. Un philosophe refusé repasse par une attente puis redemande. Si ses deux voisins mangent en alternance, il peut être refusé indéfiniment. Il faudrait, par exemple, une file d'attente des demandes dans le superviseur ou une priorité au plus ancien demandeur.

**Point unique de défaillance.** Le superviseur centralise tout. S'il tombe, plus personne ne mange : la résilience évite les plantages en cascade, mais ne remplace pas le service. Son état (les fourchettes) est en mémoire et se perd au redémarrage. Si un philosophe est en train de manger à ce moment-là, le superviseur redémarré considère ses fourchettes comme libres et peut les donner à un voisin : **l'exclusion mutuelle n'est alors plus garantie** jusqu'à la fin de ce repas. La libération qui suit est sans effet, grâce à l'idempotence. Pour corriger cela, il faudrait persister l'état du superviseur (base de données, ou reconstruction à partir des événements Kafka FORK_ACQUIRED / FORK_RELEASED).

**Fallback et sécurité.** Le fallback répond toujours « fourchette refusée », jamais « accordée ». Le mode dégradé ne peut donc pas violer l'exclusion mutuelle.

**Pistes non réalisées (hors périmètre) :** protocole distribué par jetons sans superviseur (3.3), verrou distribué ZooKeeper (3.4), Kubernetes et chaîne CI/CD (6).
