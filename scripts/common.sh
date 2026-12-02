#!/usr/bin/env bash
# Fonctions partagees par les scripts de demo.
cd "$(dirname "$0")/.." || exit 1

SUP=http://localhost:8081
MON=http://localhost:8080

titre() { printf '\n\033[1;34m=== %s ===\033[0m\n' "$*"; }
pause() { read -r -p $'\nAppuie sur Entree pour continuer...' _; }

# Attend qu'une URL reponde (max 120 s)
attendre() {
  local url=$1 n=0
  printf 'Attente de %s ' "$url"
  until curl -s -o /dev/null "$url"; do
    n=$((n+1)); [ $n -gt 120 ] && { echo " -> abandon"; return 1; }
    printf '.'; sleep 1
  done
  echo " OK"
}

# Affiche une ligne par philosophe : etat, fourchettes, circuit breaker, fallbacks
etat_philosophes() {
  for i in 0 1 2 3 4; do
    local s
    s=$(curl -s --max-time 2 "http://localhost:809$i/status") || { echo "P$i : injoignable"; continue; }
    echo "P$i : $(echo "$s" | grep -o '"state":"[A-Z]*"') $(echo "$s" | grep -o '"heldForks":\[[0-9,]*\]') \
$(echo "$s" | grep -o '"circuitBreaker":"[A-Z_]*"') $(echo "$s" | grep -o '"fallbacks":[0-9]*') \
$(echo "$s" | grep -o '"meals":[0-9]*')"
  done
}

fourchettes() {
  echo "Superviseur : $(curl -s --max-time 4 $SUP/forks || echo 'injoignable')"
}

compteurs_moniteur() {
  local s
  s=$(curl -s --max-time 2 $MON/api/state) || { echo "Moniteur injoignable"; return; }
  # head -1 : seuls les compteurs globaux (les memes champs existent aussi pour chaque philosophe)
  echo "Moniteur : $(echo "$s" | grep -o '"received":[0-9]*' | head -1) $(echo "$s" | grep -o '"caughtUp":[0-9]*' | head -1) \
$(echo "$s" | grep -o '"gaps":[0-9]*' | head -1) $(echo "$s" | grep -o '"duplicates":[0-9]*' | head -1) \
$(echo "$s" | grep -o '"deadlockSuspected":[a-z]*' | head -1)"
}
