#!/usr/bin/env bash
# Runs every scenario of README.md against the example, while it runs: trips confirmed, declined, refused, cancelled,
# a hotel answer lost then checked, a hotel unreachable then retried, a loyalty answer lost then replayed, and trips
# left without payment, which stop for a human (NO_SIGNAL). Then it waits for the recovery job and prints each trip.
#
#   ./scenarios.sh                  every scenario, waits for them all (about 4 minutes), prints the trips
#   ./scenarios.sh --no-wait        the same, without waiting: watch the console instead
#   ./scenarios.sh --resolve        then marks the stuck trips paid by hand, through the admin API
#   URL=http://localhost:9090 ./scenarios.sh
#
# Needs bash and curl. Guests are made up: Restful Booker is a public demo server.
set -euo pipefail

URL=${URL:-http://localhost:8080}
OPERATOR=${OPERATOR:-operator:operator}
WAIT=true
RESOLVE=false
for arg in "$@"; do
  case $arg in
    --no-wait) WAIT=false ;;
    --resolve) RESOLVE=true ;;
    -h | --help) sed -n '2,11p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
    *) echo "Unknown option: $arg (see --help)" >&2; exit 2 ;;
  esac
done

if ! curl -sf -o /dev/null "$URL/"; then
  echo "No example service on $URL: start it first (docker compose up -d, then ../../gradlew run)." >&2
  exit 1
fi

# ---- Helpers --------------------------------------------------------------------------------------------------

# A field of a flat JSON answer, as text: "status" of {"id":3,"status":"BOOKING",...} is BOOKING; null is empty.
field() { sed -n "s/.*\"$1\":\"\{0,1\}\([^\",}]*\)\"\{0,1\}[,}].*/\1/p" <<<"$2" | head -n 1 | sed 's/^null$//'; }

# Books a trip, prints what came back, and leaves its id in $TRIP.
book() { # guest checkIn checkOut currency nightlyEur
  local answer code
  answer=$(curl -s -w '\n%{http_code}' -X POST "$URL/trips" -H 'Content-Type: application/json' \
    -d "{\"guest\":\"$1\",\"checkIn\":\"$2\",\"checkOut\":\"$3\",\"currency\":\"$4\",\"nightlyEur\":$5}")
  code=$(tail -n 1 <<<"$answer")
  answer=$(sed '$d' <<<"$answer")
  TRIP=$(field id "$answer")
  printf '  trip %-3s %-16s %s -> %s, %s %s\n' "$TRIP" "$1" "$code" "$(field status "$answer")" \
    "$(field stepStatus "$answer")" "$(field step "$answer")"
}

# The next call of a step goes through this fault, once: see Faults.kt.
fault() { curl -sf -o /dev/null -X PUT "$URL/faults/$1" -H 'Content-Type: application/json' -d "{\"fault\":\"$2\"}"; }

# The payment provider's webhook; then a moment for the saga to go on in the background.
pay() { curl -sf -o /dev/null -X POST "$URL/trips/$1/payment" -H 'Content-Type: application/json' -d "{\"paid\":$2}"; sleep 3; }

cancel() { curl -s -o /dev/null -X POST "$URL/trips/$1/cancel"; }

section() { printf '\n== %s\n' "$1"; }

# The faults are per step, not per trip: the scenarios run one after the other, so that each fault goes to its trip.
FIRST=""
remember() { FIRST=${FIRST:-$TRIP}; }

# ---- The scenarios --------------------------------------------------------------------------------------------

section "Booked and paid: CONFIRMED"
book "Alice Martin" 2027-01-10 2027-01-13 USD 140; remember; pay "$TRIP" true
book "Bruno Keller" 2027-02-02 2027-02-05 CHF 180; pay "$TRIP" true
book "Chloe Dubois" 2027-02-14 2027-02-16 EUR 110; pay "$TRIP" true

section "Payment declined: the hotel booking cancelled, CANCELLED"
book "Gina Rossi" 2027-04-12 2027-04-14 EUR 120; pay "$TRIP" false

section "The hotel refuses: 422 at once, the quote has nothing to undo"
fault hotel REFUSED
book "Ines Duarte" 2027-05-10 2027-05-12 EUR 200

section "The customer cancels while the payment is awaited"
book "Klara Horvat" 2027-06-01 2027-06-03 EUR 120; cancel "$TRIP"

section "The hotel's answer lost: checked after the settle delay, found, then paid"
fault hotel TIMEOUT_AFTER_APPLY
book "Mara Kowalski" 2027-06-20 2027-06-23 EUR 125; CHECKED=$TRIP

section "The hotel unreachable: retried after a backoff, without a check"
fault hotel NOT_SENT
book "Olga Petrova" 2027-07-10 2027-07-12 EUR 115; RETRIED=$TRIP

section "The loyalty card's answer lost: replayed with the same key after a backoff"
book "Pablo Garcia" 2027-07-20 2027-07-25 USD 150
fault loyalty TIMEOUT_AFTER_APPLY
pay "$TRIP" true

section "No payment: stuck for a human (NO_SIGNAL) after 3 minutes"
book "Quentin Faure" 2027-08-01 2027-08-03 EUR 130; STUCK1=$TRIP
book "Rosa Jimenez" 2027-08-10 2027-08-14 MXN 100; STUCK2=$TRIP
LAST=$TRIP

# ---- Waiting for the background work --------------------------------------------------------------------------

status() { curl -s "$URL/trips/$1"; }

if $WAIT; then
  section "Waiting for the recovery job"
  # The hotel check comes after the settle delay (20 s), then the trip waits for its payment: paid here.
  until [ "$(field stepStatus "$(status "$CHECKED")")" = WAITING ]; do sleep 2; done
  echo "  trip $CHECKED: the check found the booking, paying it"
  pay "$CHECKED" true
  # The retried hotel call comes after a backoff of up to a minute; that trip is then paid too.
  until [ "$(field stepStatus "$(status "$RETRIED")")" = WAITING ]; do sleep 2; done
  echo "  trip $RETRIED: the hotel booked on retry, paying it"
  pay "$RETRIED" true
  # The trips left without payment stop at their 3-minute timeout.
  echo "  trips $STUCK1 and $STUCK2: waiting for their payment timeout (3 minutes)..."
  until [ "$(field stuckReason "$(status "$STUCK2")")" = NO_SIGNAL ]; do sleep 5; done
  # And everything else settles: no trip still in progress, but those stuck.
  for id in $(seq "$FIRST" "$LAST"); do
    until [ "$(field saga "$(status "$id")")" != RUNNING ] || [ -n "$(field stuckReason "$(status "$id")")" ]; do sleep 2; done
  done
fi

# ---- Resolving the stuck trips by hand --------------------------------------------------------------------------

if $RESOLVE; then
  section "Resolving the stuck trips: payment marked done by hand (admin API)"
  for id in "$STUCK1" "$STUCK2"; do
    until [ "$(field stuckReason "$(status "$id")")" = NO_SIGNAL ]; do sleep 5; done
    saga=$(field id "$(curl -s -u "$OPERATOR" "$URL/admin/sagas/by-key?key=trip:$id")")
    answer=$(curl -s -u "$OPERATOR" -X POST "$URL/admin/sagas/$saga/mark-done" -H 'Content-Type: application/json' \
      -d '{"output": {"paid": true, "reference": "PAY-BY-HAND"}}')
    echo "  trip $id: saga $saga -> $(field state "$answer")"
  done
  sleep 3
fi

# ---- The trips ------------------------------------------------------------------------------------------------

section "The trips"
printf '  %-5s %-10s %-10s %-11s %-10s %s\n' TRIP STATUS SAGA STEP STUCK "FAILURE REASON"
for id in $(seq "$FIRST" "$LAST"); do
  answer=$(status "$id")
  reason=$(field failureReason "$answer"); reason=${reason#dev.octogene.akta.StepRejected: }
  printf '  %-5s %-10s %-10s %-11s %-10s %s\n' "$id" "$(field status "$answer")" "$(field saga "$answer")" \
    "$(field stepStatus "$answer")" "$(field stuckReason "$answer")" "$reason"
done
printf '\nThe console: %s/admin/console (%s)\n' "$URL" "$OPERATOR"
