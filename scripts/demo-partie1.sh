#!/usr/bin/env bash
# Partie 1 : philosophes gates. 5 instances independantes publient HUNGRY / EATING / DONE dans Kafka.
source "$(dirname "$0")/common.sh"

titre "Partie 1 - Philosophes gates (mode INDEPENDENT)"
MODE=INDEPENDENT docker compose up -d --build
# Moniteur redemarre : son etat est en memoire, on repart donc d'un tableau de bord vide pour cette demo
docker compose restart monitor >/dev/null
attendre $MON/api/state
for i in 0 1 2 3 4; do attendre "http://localhost:809$i/status"; done

echo
echo "Ouvre le tableau de bord : $MON"
echo "Les philosophes mangent en meme temps (aucune ressource partagee)."
sleep 10
compteurs_moniteur
etat_philosophes

titre "Historique de P0 trie par horloge logique"
curl -s "$MON/api/history/P0/ordered" | head -c 1200; echo
