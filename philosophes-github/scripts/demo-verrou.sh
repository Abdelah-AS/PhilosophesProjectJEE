#!/usr/bin/env bash
# Partie 3.1 / 3.2 : deux demandes SIMULTANEES sur des paires qui partagent F1.
#   P0 veut F0+F1, P1 veut F1+F2.
#   Sans verrou : les deux peuvent etre acceptees (F1 donnee deux fois).
#   Avec verrou : une seule est acceptee.
source "$(dirname "$0")/common.sh"

docker compose up -d --build supervisor
attendre $SUP/forks
# On arrete les philosophes pour que seules nos deux requetes touchent aux fourchettes
docker compose stop philosopher-0 philosopher-1 philosopher-2 philosopher-3 philosopher-4 >/dev/null 2>&1

essai() {
  local locked=$1
  curl -s -X POST $SUP/admin/reset >/dev/null
  # fenetre de course de 300 ms entre "verifier" et "reserver" pour rendre le probleme visible
  curl -s -X POST "$SUP/admin/chaos?raceWindowMs=300" >/dev/null
  curl -s -X POST "$SUP/forks/pair/take?philosopher=P0&left=0&right=1&locked=$locked" > /tmp/p0.json &
  curl -s -X POST "$SUP/forks/pair/take?philosopher=P1&left=1&right=2&locked=$locked" > /tmp/p1.json &
  wait
  echo "P0 : $(cat /tmp/p0.json)"
  echo "P1 : $(cat /tmp/p1.json)"
  fourchettes
}

titre "3.1 SANS verrou (locked=false)"
essai false
echo "-> si les deux ont granted=true, F1 a ete attribuee deux fois : la section critique n'est pas protegee."

titre "3.2 AVEC verrou (locked=true)"
essai true
echo "-> un seul granted=true : la verification et la reservation des deux fourchettes sont atomiques."

curl -s -X POST "$SUP/admin/chaos?raceWindowMs=0" >/dev/null
curl -s -X POST $SUP/admin/reset >/dev/null
