# Events

Every change to a saga writes one entry to `saga_log`: its time, the step, the event, a detail, the author of a manual action, and the trace id. Event names are stored and read by queries and dashboards: they never change.

## Call outcomes

Logged as `<action>:<outcome>`, on the step that ran.

| Event | Meaning |
|---|---|
| `EXECUTE:Done` | The call worked. The detail gives the output's `ref` (from `logAs`) |
| `EXECUTE:Rejected` | Refused, nothing applied: the saga compensates |
| `EXECUTE:NotSent` | The request never left: retried later |
| `EXECUTE:Unknown` | It may have been applied: checked later, or replayed with the key |

A replay of an idempotent step is logged as an execution (`EXECUTE:Done`, `EXECUTE:Unknown`…): there is no `REPLAY:` event, even though a saga's `callAction` shows `REPLAY` while the replay is in flight.
| `EXECUTE:OutputUnstorable`, `CHECK:OutputUnstorable` | The call was made, but its output cannot be stored: stuck |
| `CHECK:Done` | The check found the effect: it becomes the output |
| `CHECK:NotDone` | Not applied: executed again |
| `CHECK:CannotTell` | The check cannot decide: stuck |
| `CHECK:CheckFailed` | The lookup itself threw: checked again later |
| `CHECK:Rejected` | The check found the call refused (it threw `StepRejected`), or a signal step's timeout check found nothing: the saga compensates. A value a timeout check found is stored as the signal, and `onSignal` decides on it as for any signal |
| `COMPENSATE:Compensated` | The step was undone |
| `COMPENSATE:CompensationFailed` | The undo failed: retried later |

## Engine events

| Event | Meaning |
|---|---|
| `CREATED` | The saga was created |
| `LOCK_EXPIRED` | A call's lock expired: the pod died, or the call never recorded its outcome |
| `LATE_RESULT_IGNORED` | A call ended after its lock expired and another pod took over: its outcome is dropped |
| `RECORD_FAILED` | The outcome could not be recorded (`onSignal` threw, a constraint or the database failed): stuck, with what it established kept |
| `FINISHED` | The saga's `onCompleted` or `onFailed` ran, and it ended: the detail is `COMPLETED` or `FAILED`. Only for a saga that declares the hook; one without ends with its last outcome |
| `HOOK_FAILED` | The saga's hook threw: run again after backoff, or stuck (`HOOK_FAILED`) after `maxAttempts` in a row |
| `RESUME_FAILED` | `resumeDue`, or the run after a manual action, could not run the saga (a database error, unreadable data, an unknown type): postponed, or stuck (`RESUME_FAILING`) after `maxAttempts` in a row |
| `KEY_EXPIRED` | An idempotent step's key may be forgotten: stuck, no call made |
| `NOTHING_TO_UNDO` | Compensation passed over a step with nothing to undo (no `compensate`, or a signal step): no call made |
| `NOT_CALLED` | A long pause after a claim (GC, a stalled thread) left no time to call before its lock expires: the step is released as it was, due at once, no attempt used |

## Signals and cancellation

| Event | Meaning |
|---|---|
| `WAIT_STARTED` | A signal step started waiting. The detail gives the signal and the deadline |
| `SIGNAL_RECEIVED` | A signal arrived. The detail says `delivered` (the step woken), `stored`, `consumed (stored earlier)` (`onSignal` ran on it), or `ignored` with why |
| `WAIT_TIMED_OUT` | The timeout passed without the signal: checked, or stuck |
| `CANCEL_REQUESTED` | `cancel` was called. The detail gives the reason, followed by `(already compensating: nothing changed)` when the saga was already undoing its steps for another reason. The actor is who cancelled |
| `CANCELLED` | A cancellation that waited took effect at the next claim (after a manual retry, for example) |

## Manual actions

`MANUAL_RETRY`, `MANUAL_DONE`, `MANUAL_ABORT`, `MANUAL_COMPENSATED`: each with its author in `actor`. A retry with a fresh key says so in its detail (`newKey: generation 1`).

## Reading the history

```kotlin
engine.history(sagaId).forEach { println("${it.at} ${it.stepName} ${it.event} ${it.detail.orEmpty()}") }
```

```sql
-- Everything that happened to one business key. Both states are named, so that PostgreSQL uses the two
-- partial indexes on business_key; on business_key alone, it would scan the whole saga table.
SELECT l.at, s.type, l.step_name, l.event, l.detail, l.actor, l.trace_id
FROM saga_log l JOIN saga s ON s.id = l.saga_id
WHERE s.business_key = :key
  AND (s.state IN ('RUNNING', 'COMPENSATING', 'FINISHING') OR s.state IN ('COMPLETED', 'FAILED'))
ORDER BY l.at, l.id;
```

No entry ever contains an input, an output or a signal value: only identifiers given by `logAs`, and error messages. An error reading stored data names the field, and at most the one value that could not be read ([Saga data](../how-it-works/saga-data.md#personal-data)).
