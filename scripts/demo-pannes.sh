#!/usr/bin/env bash
# Partie 4 : tests de panne (TP5 Resilience4j + TP3 Kafka).
#  A. Superviseur LENT        -> Timeout (2 s) + Retry + Fallback
#  B. Superviseur ARRETE      -> Retry, puis Circuit Breaker OPEN, Fallback immediat
#  C. Superviseur REDEMARRE   -> HALF_OPEN puis CLOSED, les philosophes remangent
#  D. Moniteur ARRETE         -> les philosophes continuent de publier ; au redemarrage il rattrape tout
source "$(dirname "$0")/common.sh"

export MODE=${MODE:-LOCKED}
titre "Demarrage en mode $MODE"
docker compose up -d --build
attendre $SUP/forks
attendre $MON/api/state
sleep 8
etat_philosophes

# ------------------------------------------------------------------ A
titre "A. Superviseur LENT : chaque reponse prend 3 s (timeout configure a 2 s)"
curl -s -X POST "$SUP/admin/chaos?delayMs=3000"; echo
echo "Observe les logs :  docker compose logs -f philosopher-0   ([RETRY], [FALLBACK], [CIRCUIT BREAKER])"
sleep 15
etat_philosophes
pause
curl -s -X POST "$SUP/admin/chaos?delayMs=0&failRate=0"; echo
echo "Superviseur de nouveau rapide."
sleep 12
etat_philosophes

# ------------------------------------------------------------------ B
titre "B. ARRET du superviseur"
docker compose stop supervisor
echo "Les philosophes ne plantent pas : fallback = 'pas de fourchette', ils reessaient."
sleep 15
etat_philosophes
echo "-> circuitBreaker doit etre OPEN : les appels sont bloques sans meme contacter le superviseur."
pause

# ------------------------------------------------------------------ C
titre "C. REDEMARRAGE du superviseur"
docker compose start supervisor
attendre $SUP/forks
echo "Apres 10 s en OPEN, le circuit passe en HALF_OPEN, 2 appels de test reussissent -> CLOSED."
sleep 15
etat_philosophes
fourchettes
pause

# ------------------------------------------------------------------ D
titre "D. ARRET du moniteur pendant 20 s"
compteurs_moniteur
docker compose stop monitor
echo "Moniteur arrete. Les philosophes continuent de publier dans Kafka..."
sleep 20
docker compose start monitor
attendre $MON/api/state
sleep 5
compteurs_moniteur
echo
echo "-> 'caughtUp' = evenements emis pendant l'arret et recuperes au redemarrage (offsets du groupe Kafka)."
echo "-> 'gaps' doit rester a 0 : aucun evenement perdu (verifie grace a l'horloge logique)."
echo "Tableau de bord : $MON  (les evenements rattrapes sont signales en bleu dans l'historique)"
