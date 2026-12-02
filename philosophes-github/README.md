# Dîner des philosophes en microservices

Projet de Master Informatique. Périmètre retenu :

| Partie du sujet | Contenu | Statut |
|---|---|---|
| 1 – Philosophes gâtés | 5 instances `philosopher-service`, événements HUNGRY / EATING / DONE dans **Kafka** avec horloge logique, `monitor-service` + tableau de bord | ✅ |
| 2 – Superviseur central | `supervisor-service` naïf (REST), démonstration de l'**interblocage** | ✅ |
| 3.2 – Verrou (bonus) | réservation atomique des deux fourchettes, test de deux demandes simultanées | ✅ |
| 4 – Tests de panne | timeout, retry, circuit breaker, fallback (**Resilience4j**) + arrêt/reprise du moniteur | ✅ |
| 6 – Lancement | **Docker Compose** (Kafka KRaft + 3 services, 5 philosophes) | ✅ |
| 7 – Rendu | code, instructions, rapport ([RAPPORT.md](RAPPORT.md)) | ✅ |

Hors périmètre (choix du groupe) : protocole par jetons (3.3), ZooKeeper (3.4), Master–Worker (5), Kubernetes et CI/CD.

---

## 1. Ce qu'il faut installer (une seule fois)

1. **Docker Desktop** : https://www.docker.com/products/docker-desktop/ → installer, puis le lancer (la baleine doit être verte).
2. **Git** : https://git-scm.com/downloads (sous Windows, cela installe aussi **Git Bash**, nécessaire pour les scripts `.sh`).

C'est tout : Java et Maven ne sont **pas** nécessaires, la compilation se fait dans Docker.
(Pour lancer les tests en dehors de Docker, il faut Java 17+ et Maven 3.9+.)

## 2. Lancer le projet

Ouvrir un terminal (Git Bash sous Windows) dans le dossier du projet :

```bash
docker compose up --build
```

La première fois, comptez 3 à 5 minutes (téléchargement des images et des dépendances). Ensuite :

| Adresse | Quoi |
|---|---|
| http://localhost:8080 | **Tableau de bord** du moniteur |
| http://localhost:8081/forks | État des fourchettes (superviseur) |
| http://localhost:8090/status … :8094/status | État de chaque philosophe P0…P4 |
| http://localhost:8090/actuator/circuitbreakers | État du circuit breaker de P0 |

Arrêter : `Ctrl+C`, puis `docker compose down`.

### Choisir la version (partie 1, 2 ou 3.2)

Dans le fichier `.env`, changer `MODE=` :

- `INDEPENDENT` → partie 1 (pas de ressource partagée)
- `NAIVE` → partie 2 (superviseur naïf, interblocage possible)
- `LOCKED` → partie 3.2 (verrou, pas d'interblocage)

ou directement : `MODE=NAIVE docker compose up --build`

## Démonstration depuis le navigateur

Après le démarrage de Docker Compose, ouvrir [le tableau de bord](http://localhost:8080).
La page est servie par un contrôleur Spring MVC et un template Thymeleaf.
Le tableau, les compteurs et l'historique se mettent à jour via les API du moniteur.

- **Indépendants** : observer plusieurs philosophes manger simultanément et consulter leurs événements Kafka.
- **Interblocage** : lancer le mode naïf. La pause entre les demandes est allongée pour laisser les philosophes obtenir leur fourchette gauche. Le bandeau indique un interblocage probable. **Avec verrou** relance ensuite les philosophes en mode tout ou rien.
- **Comparer sans et avec verrou** : lancer deux demandes concurrentes sur une table de test. L'interface affiche les deux réponses pour chaque version.
- **Résilience HTTP** : passer en mode **Avec verrou**, ralentir le superviseur ou simuler des réponses 503, puis le rétablir. Le filtre **Résilience** affiche les retries, les fallbacks et les transitions du circuit.
- **Consommation Kafka** : arrêter le consommateur quelques secondes et le relancer. Le serveur web reste disponible pendant que les producteurs continuent à émettre. La reprise utilise le même groupe Kafka et affiche un compteur de rattrapage sur la période observée. Le tableau conserve son état en mémoire pendant cet exercice. Les scripts ci-dessous permettent aussi d'arrêter les conteneurs eux-mêmes.

Le scénario HTTP 503 simule une indisponibilité des endpoints des fourchettes et garde leur interface d'administration joignable.
Le profil de démonstration est activé dans le fichier Compose.

## 3. Scripts de démonstration

Dans le dossier `scripts/` (à lancer depuis la racine du projet, avec Git Bash sous Windows) :

| Script | Ce qu'il montre |
|---|---|
| `./scripts/demo-partie1.sh` | Partie 1 : philosophes indépendants, événements dans Kafka, historique ordonné par horloge logique |
| `./scripts/demo-interblocage.sh` | Partie 2 : attend l'interblocage et l'affiche (bandeau rouge sur le tableau de bord) |
| `./scripts/demo-verrou.sh` | Partie 3.1 / 3.2 : deux demandes simultanées, sans verrou puis avec verrou |
| `./scripts/demo-pannes.sh` | Partie 4 : superviseur lent, arrêté, redémarré ; moniteur arrêté puis redémarré |

Pendant `demo-pannes.sh`, ouvrir un deuxième terminal pour voir les mécanismes en direct :

```bash
docker compose logs -f philosopher-0
```

On y voit les lignes `[RETRY]`, `[FALLBACK]` et `[CIRCUIT BREAKER] ... CLOSED -> OPEN`.

### Injecter des pannes à la main

```bash
curl -X POST "http://localhost:8081/admin/chaos?delayMs=3000"   # superviseur lent (3 s)
curl -X POST "http://localhost:8081/admin/chaos?failRate=100"   # superviseur répond 503
curl -X POST "http://localhost:8081/admin/chaos?delayMs=0&failRate=0"  # retour à la normale
docker compose stop supervisor     # arrêt complet
docker compose start supervisor    # redémarrage
docker compose stop monitor        # le moniteur rate des événements...
docker compose start monitor       # ...et les rattrape au redémarrage
curl -X POST http://localhost:8081/admin/reset   # libérer toutes les fourchettes (sortir d'un interblocage)
```

## 4. Lancer les tests

```bash
mvn test                      # les 3 microservices (Java 17+ et Maven requis)
cd supervisor-service && mvn test   # un seul service
```

Sans Maven installé, avec Docker uniquement :

```bash
docker run --rm -v "$PWD":/src -w /src maven:3.9-eclipse-temurin-17 mvn -q test
```

## 5. Architecture

```
                 HTTP REST (fourchettes)                Kafka topic "philosopher-events"
 philosopher-0 ─┐   + Resilience4j                     (clé = id du philosophe, 3 partitions)
 philosopher-1 ─┤ ───────────────────► supervisor        ┌──────────────────────────┐
 philosopher-2 ─┼──────────────────────────────────────► │          Kafka           │ ──► monitor ──► tableau de bord
 philosopher-3 ─┤     HUNGRY / EATING / DONE ...         └──────────────────────────┘      :8080
 philosopher-4 ─┘
```

```
.
├── docker-compose.yml          lancement de toute la démo
├── .env                        mode et durées
├── supervisor-service/         attribution des fourchettes (naïf / verrou) + injection de pannes
├── philosopher-service/        boucle du philosophe, producteur Kafka, client Resilience4j
├── monitor-service/            consommateur Kafka, état, historique, détection trous / interblocage
├── scripts/                    scripts de démonstration
└── RAPPORT.md                  rapport technique et résultats des tests
```

## 6. Pour préparer la soutenance

Le sujet demande de savoir **expliquer et défendre** chaque choix. Avant l'oral, assurez-vous de savoir répondre à ces questions (les réponses sont dans `RAPPORT.md` et dans les commentaires du code) :

1. Pourquoi l'horloge logique se réduit-elle ici à un simple compteur local ?
2. Pourquoi la clé Kafka est-elle l'identifiant du philosophe ?
3. Comment le moniteur récupère-t-il les événements publiés pendant son arrêt ?
4. Quelles sont les 4 conditions de Coffman, et laquelle la version avec verrou supprime-t-elle ?
5. Pourquoi le fallback est-il placé sur `@Retry` et pas sur `@CircuitBreaker` ?
6. Que se passe-t-il si une demande expire (timeout) alors que le superviseur avait accordé la fourchette ?
7. La version avec verrou garantit-elle l'équité ? (Réponse : non, voir le rapport.)
