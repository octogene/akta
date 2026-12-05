# akta example: trip booking

A small Ktor service that books trips across free public APIs, with [akta](../../README.md) keeping each booking
all done or all undone. It shows akta as it is meant to be used: a saga started from an HTTP request that answers
within seconds, a recovery job that finishes the rest, a payment that arrives later as a signal, PostgreSQL for the
state, and the operators' console to resolve what gets stuck.

A trip is four steps:

| Step | System | What it shows |
|---|---|---|
| `quote` | [Frankfurter](https://frankfurter.dev): today's exchange rate | A read: after a timeout, run again (`check { NotDone }`); nothing to undo |
| `hotel` | [Restful Booker](https://restful-booker.herokuapp.com): a hotel booking | No idempotency key: after a timeout, the engine **searches** for the booking (`checkByLookup`); undone by cancelling it |
| `payment` | none: the payment provider's webhook | A step that **waits for a signal**, holding no thread; refused payment: everything undone |
| `loyalty` | [Swagger Petstore](https://petstore.swagger.io), standing in for a loyalty system | An **idempotent** step: the card's id comes from akta's idempotency key, so a timeout is **replayed**, not checked |

The free APIs rarely fail when you want them to, so every call goes through a switch that can make the next call of
a step time out after being applied, be refused, or never leave (`PUT /faults/{step}`).

## Running it

You need Docker and Java 21. From this directory:

```sh
docker compose up -d                          # PostgreSQL, on port 5433
../../gradlew run                             # the service, on http://localhost:8080
```

The build takes akta from this repository (`includeBuild` in `settings.gradle.kts`); remove that line to use the
version published on Maven Central, as your own project does. The service creates akta's tables from the
`schema.sql` that `akta-exposed` ships, and its own `trip` table, on first start.

Each line of akta's history is logged as it commits, so the service's output tells each trip's story:

```
quote EXECUTE:Done ref=260 USD
hotel EXECUTE:Done ref=booking 5018
payment WAIT_STARTED signal 'payment' until …
payment SIGNAL_RECEIVED delivered ref=PAY-1-7374
loyalty EXECUTE:Done ref=card 3433858642344828315
- FINISHED COMPLETED
```

The console is on <http://localhost:8080/admin/console>, and the admin API on `/admin/sagas`: login
`operator` / `operator`.

**The free APIs are shared demo servers.** Use made-up names: a guest's name is sent to Restful Booker, which anyone
can read. And Restful Booker resets its data every few minutes: a booking that disappears in a reset is gone for the
saga too (a check then finds nothing, and books again; a cancellation finds nothing to cancel).

## Scenarios

All of them at once, while the service runs: [`scenarios.sh`](scenarios.sh) books a trip for each scenario below,
waits for the recovery job (about 4 minutes, for the payment timeouts), and prints where each trip ended. With
`--resolve`, it then marks the stuck trips paid by hand through the admin API; with `--no-wait`, it leaves them to
watch in the console.

```sh
./scenarios.sh
```

One by one, the examples use [`curl`](https://curl.se); `$T` is the trip's id from the answer.

```sh
U=http://localhost:8080
book() { curl -s -w ' [%{http_code}]\n' -X POST $U/trips -H 'Content-Type: application/json' -d "$1"; }
fault() { curl -s -X PUT $U/faults/$1 -H 'Content-Type: application/json' -d "{\"fault\": \"$2\"}"; echo; }
pay() { curl -s -X POST $U/trips/$1/payment -H 'Content-Type: application/json' -d "{\"paid\": $2}"; echo; }
trip() { curl -s $U/trips/$1; echo; }
```

### A trip booked

```sh
book '{"guest": "Ada", "checkIn": "2027-01-10", "checkOut": "2027-01-12", "currency": "USD"}'
pay $T true
trip $T
```

The booking answers **202**: the quote and the hotel are done, and the saga waits for the payment, as a row in
PostgreSQL that is not due. The payment is a signal: stored at once, then the saga goes on in the background. The trip
ends `CONFIRMED`, in the same transaction as the saga's end (`onCompleted`).

### The hotel booked, but its answer lost

```sh
fault hotel TIMEOUT_AFTER_APPLY
book '{"guest": "Grace", "checkIn": "2027-02-01", "checkOut": "2027-02-04", "currency": "GBP"}'
trip $T                      # CHECKING
```

The booking was made, but the service never heard back: an **unknown outcome**. akta does not book again: it waits
the settle delay (20 seconds here), then searches Restful Booker for a booking under the saga's reference. It finds
it, takes it as the step's output, and goes on: `hotel CHECK:Done ref=booking …`. One booking, not two.

### The payment declined

```sh
book '{"guest": "Alan", "checkIn": "2027-03-01", "checkOut": "2027-03-02"}'
pay $T false
trip $T                      # CANCELLED
```

`onSignal` refuses the payment (`StepRejected`): the steps done are undone, last to first. The hotel booking is
cancelled (`hotel COMPENSATE:Compensated`), the quote has nothing to undo (`quote NOTHING_TO_UNDO`), and the trip
ends `CANCELLED`, with the reason in `failureReason`.

### The hotel refuses

```sh
fault hotel REFUSED
book '{"guest": "Barbara", "checkIn": "2027-03-01", "checkOut": "2027-03-02"}'      # 422
```

Refused, nothing applied: the request answers **422** at once, the quote having nothing to undo.

### The hotel unreachable

```sh
fault hotel NOT_SENT
book '{"guest": "Edsger", "checkIn": "2027-04-01", "checkOut": "2027-04-03"}'
trip $T                      # READY, with lastError: connection refused
```

The request never left, so it is safe to send again: the recovery job retries it after a backoff (1 minute here),
without a check.

### The loyalty card's answer lost

```sh
fault loyalty TIMEOUT_AFTER_APPLY
book '{"guest": "Barbara", "checkIn": "2027-03-01", "checkOut": "2027-03-02"}'
pay $T true
trip $T                      # REPLAYING, then CONFIRMED a minute later
```

An idempotent step: after the unknown outcome, the engine **replays** the call with the same key, after a backoff,
instead of checking. The card's id comes from that key, so the replay writes the same card, not a second one.

### The customer cancels

```sh
book '{"guest": "Edsger", "checkIn": "2027-04-01", "checkOut": "2027-04-03"}'
curl -s -X POST $U/trips/$T/cancel
```

The hotel booking is cancelled at once. During a call, the cancellation waits for its outcome, then undoes that call
too if it was applied.

### No payment: a human decides

```sh
book '{"guest": "Margaret", "checkIn": "2027-05-01", "checkOut": "2027-05-03"}'
# wait 3 minutes
trip $T                      # STUCK, NO_SIGNAL
```

The payment step has no check, so at its timeout the saga stops for a human (`NO_SIGNAL`). In the console, the saga's
page says what happened and offers what it accepts now: *Mark done* with the payment by hand
(`{"paid": true, "reference": "PAY-BY-HAND"}`), which `onSignal` accepts or refuses like any payment, or *Abort*,
which undoes the hotel. Or with the admin API:

```sh
curl -s -u operator:operator -X POST $U/admin/sagas/<saga id>/mark-done \
  -H 'Content-Type: application/json' -d '{"output": {"paid": true, "reference": "PAY-BY-HAND"}}'
```

## The code

| File | What it holds |
|---|---|
| [`TripSaga.kt`](src/main/kotlin/dev/octogene/akta/example/TripSaga.kt) | The saga: its steps, how each one answers "was I applied?", its undos and hooks |
| [`Clients.kt`](src/main/kotlin/dev/octogene/akta/example/Clients.kt) | The three APIs, and how an HTTP failure becomes `StepNotSent`, `StepRejected` or an unknown outcome |
| [`Main.kt`](src/main/kotlin/dev/octogene/akta/example/Main.kt) | The wiring: PostgreSQL, the engine, the routes, the recovery job, the console |
| [`Trips.kt`](src/main/kotlin/dev/octogene/akta/example/Trips.kt) | The business table, written in the saga's transactions |
| [`Faults.kt`](src/main/kotlin/dev/octogene/akta/example/Faults.kt) | The switch that makes a call fail on demand |

The delays are short, to watch a saga recover: a 20-second settle delay, a 1-minute backoff at most. In production, the
settle delay goes above the longest time an external system may still apply a request: see
[Timing and budgets](https://octogene.github.io/akta/operations/timing/).
