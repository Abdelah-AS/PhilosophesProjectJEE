#!/usr/bin/env bash
# Partie 2 : superviseur naif. Chaque philosophe prend sa fourchette gauche puis attend la droite
# -> si tous prennent leur gauche en meme temps, plus personne ne peut manger : INTERBLOCAGE.
source "$(dirname "$0")/common.sh"

titre "Partie 2 - Superviseur naif (mode NAIVE)"
# Durees courtes et identiques + longue pause entre les deux fourchettes : l'interblocage arrive vite.
export MODE=NAIVE THINK_MIN_MS=200 THINK_MAX_MS=400 EAT_MIN_MS=300 EAT_MAX_MS=600 PAUSE_BETWEEN_FORKS_MS=1500
docker compose up -d --build
docker compose restart supervisor >/dev/null   # repartir avec toutes les fourchettes libres
docker compose up -d --force-recreate philosopher-0 philosopher-1 philosopher-2 philosopher-3 philosopher-4
attendre $SUP/forks
attendre $MON/api/state

echo
echo "Tableau de bord : $MON   (un bandeau rouge s'affiche en cas d'interblocage)"
for t in $(seq 1 60); do
  s=$(curl -s $MON/api/state)
  if echo "$s" | grep -q '"deadlockSuspected":true'; then
    titre "INTERBLOCAGE detecte apres ~${t}x2 s"
    fourchettes
    etat_philosophes
    echo
    echo "Chaque philosophe tient sa fourchette gauche et attend la droite, tenue par son voisin."
    echo "Pour debloquer : curl -X POST $SUP/admin/reset   (ou relancer le script)"
    exit 0
  fi
  sleep 2
done
echo "Pas d'interblocage en 2 minutes (c'est aleatoire). Relance le script ou augmente PAUSE_BETWEEN_FORKS_MS."
fourchettes
