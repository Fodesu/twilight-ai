--------------------------- MODULE EffectExecution ---------------------------
(***************************************************************************
A transport-independent model of effect execution.

Dispatch and Abort contend for the initial execution-record state. Accepted
work is claimed under a fencing lease. Worker crashes release ownership but do
not alter the physical backend. A backend can finish, be cancelled, or become
Missing before its outcome is read. Missing after an attempted start has
unknown external effects; replay is allowed only for declared effects.

The model checks both Replayable and non-Replayable effects. It abstracts away
message payloads, broker delivery and provider-specific failures. Duplicate
Dispatch is an explicit action, and all delivery is at least once.
***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Workers,
    Effects,
    Replayable,
    MaxLease,
    MaxAttempts,
    MaxWorkerFailures,
    MaxBackendLosses

VARIABLES
    recordState,    \* effect -> Missing, Accepted, Settled or Aborted
    owner,          \* effect -> current executor worker, zero means none
    lease,          \* effect -> monotonically increasing fencing token
    held,           \* worker -> effect -> last acquired token, including stale tokens
    attempts,       \* effect -> physical starts
    backend,        \* effect -> physical execution status
    outcome,        \* effect -> stable terminal outcome
    cancelRequested,
    cancelAttempt,  \* number of starts when cancellation was recorded
    workerFailures,
    backendLosses

vars == <<recordState, owner, lease, held, attempts, backend, outcome,
          cancelRequested, cancelAttempt, workerFailures, backendLosses>>

NoWorker == 0
NoOutcome == "None"
TerminalBackend == {"Succeeded", "Failed", "Cancelled"}
TerminalOutcome == {"Succeeded", "Failed", "Cancelled", "Unknown"}

Owns(w, e) ==
    /\ recordState[e] = "Accepted"
    /\ owner[e] = w
    /\ held[w][e] = lease[e]
    /\ lease[e] # 0

Init ==
    /\ recordState = [e \in Effects |-> "Missing"]
    /\ owner = [e \in Effects |-> NoWorker]
    /\ lease = [e \in Effects |-> 0]
    /\ held = [w \in Workers |-> [e \in Effects |-> 0]]
    /\ attempts = [e \in Effects |-> 0]
    /\ backend = [e \in Effects |-> "Missing"]
    /\ outcome = [e \in Effects |-> NoOutcome]
    /\ cancelRequested = [e \in Effects |-> FALSE]
    /\ cancelAttempt = [e \in Effects |-> 0]
    /\ workerFailures = 0
    /\ backendLosses = 0

Dispatch(e) ==
    /\ e \in Effects
    /\ IF recordState[e] = "Missing"
       THEN recordState' = [recordState EXCEPT ![e] = "Accepted"]
       ELSE UNCHANGED recordState
    /\ UNCHANGED <<owner, lease, held, attempts, backend, outcome,
                   cancelRequested, cancelAttempt, workerFailures, backendLosses>>

Abort(e) ==
    /\ e \in Effects
    /\ IF recordState[e] = "Missing"
       THEN /\ recordState' = [recordState EXCEPT ![e] = "Aborted"]
            /\ outcome' = [outcome EXCEPT ![e] = "Aborted"]
       ELSE UNCHANGED <<recordState, outcome>>
    /\ UNCHANGED <<owner, lease, held, attempts, backend, cancelRequested,
                   cancelAttempt, workerFailures, backendLosses>>

Cancel(e) ==
    /\ e \in Effects
    /\ recordState[e] = "Accepted"
    /\ cancelRequested' = [cancelRequested EXCEPT ![e] = TRUE]
    /\ cancelAttempt' = [cancelAttempt EXCEPT ![e] = attempts[e]]
    /\ UNCHANGED <<recordState, owner, lease, held, attempts, backend, outcome,
                   workerFailures, backendLosses>>

Claim(e, w) ==
    /\ e \in Effects
    /\ w \in Workers
    /\ recordState[e] = "Accepted"
    /\ owner[e] = NoWorker
    /\ lease[e] < MaxLease
    /\ LET token == lease[e] + 1 IN
        /\ owner' = [owner EXCEPT ![e] = w]
        /\ lease' = [lease EXCEPT ![e] = token]
        /\ held' = [held EXCEPT ![w][e] = token]
    /\ UNCHANGED <<recordState, attempts, backend, outcome, cancelRequested,
                   cancelAttempt, workerFailures, backendLosses>>

Start(e, w) ==
    /\ e \in Effects
    /\ w \in Workers
    /\ Owns(w, e)
    /\ backend[e] = "Missing"
    /\ cancelRequested[e] = FALSE
    /\ attempts[e] < MaxAttempts
    /\ attempts[e] = 0 \/ e \in Replayable
    /\ attempts' = [attempts EXCEPT ![e] = attempts[e] + 1]
    /\ backend' = [backend EXCEPT ![e] = "Running"]
    /\ UNCHANGED <<recordState, owner, lease, held, outcome, cancelRequested,
                   cancelAttempt, workerFailures, backendLosses>>

BackendComplete(e, result) ==
    /\ e \in Effects
    /\ result \in {"Succeeded", "Failed"}
    /\ backend[e] = "Running"
    /\ backend' = [backend EXCEPT ![e] = result]
    /\ UNCHANGED <<recordState, owner, lease, held, attempts, outcome,
                   cancelRequested, cancelAttempt, workerFailures, backendLosses>>

BackendCancel(e) ==
    /\ e \in Effects
    /\ backend[e] = "Running"
    /\ cancelRequested[e]
    /\ backend' = [backend EXCEPT ![e] = "Cancelled"]
    /\ UNCHANGED <<recordState, owner, lease, held, attempts, outcome,
                   cancelRequested, cancelAttempt, workerFailures, backendLosses>>

LoseBackend(e) ==
    /\ e \in Effects
    /\ recordState[e] = "Accepted"
    /\ backend[e] # "Missing"
    /\ backendLosses < MaxBackendLosses
    /\ backend' = [backend EXCEPT ![e] = "Missing"]
    /\ backendLosses' = backendLosses + 1
    /\ UNCHANGED <<recordState, owner, lease, held, attempts, outcome,
                   cancelRequested, cancelAttempt, workerFailures>>

Settle(e, w) ==
    /\ e \in Effects
    /\ w \in Workers
    /\ Owns(w, e)
    /\ backend[e] \in TerminalBackend
    /\ recordState' = [recordState EXCEPT ![e] = "Settled"]
    /\ owner' = [owner EXCEPT ![e] = NoWorker]
    /\ outcome' = [outcome EXCEPT ![e] = backend[e]]
    /\ UNCHANGED <<lease, held, attempts, backend, cancelRequested,
                   cancelAttempt, workerFailures, backendLosses>>

SettleCancelledBeforeStart(e, w) ==
    /\ e \in Effects
    /\ w \in Workers
    /\ Owns(w, e)
    /\ backend[e] = "Missing"
    /\ attempts[e] = 0
    /\ cancelRequested[e]
    /\ recordState' = [recordState EXCEPT ![e] = "Settled"]
    /\ owner' = [owner EXCEPT ![e] = NoWorker]
    /\ outcome' = [outcome EXCEPT ![e] = "Cancelled"]
    /\ UNCHANGED <<lease, held, attempts, backend, cancelRequested,
                   cancelAttempt, workerFailures, backendLosses>>

SettleUnknown(e, w) ==
    /\ e \in Effects
    /\ w \in Workers
    /\ Owns(w, e)
    /\ backend[e] = "Missing"
    /\ attempts[e] > 0
    /\ e \notin Replayable \/ cancelRequested[e] \/ attempts[e] = MaxAttempts
    /\ recordState' = [recordState EXCEPT ![e] = "Settled"]
    /\ owner' = [owner EXCEPT ![e] = NoWorker]
    /\ outcome' = [outcome EXCEPT ![e] = "Unknown"]
    /\ UNCHANGED <<lease, held, attempts, backend, cancelRequested,
                   cancelAttempt, workerFailures, backendLosses>>

WorkerCrash(w) ==
    /\ w \in Workers
    /\ workerFailures < MaxWorkerFailures
    /\ owner' = [e \in Effects |-> IF owner[e] = w THEN NoWorker ELSE owner[e]]
    /\ workerFailures' = workerFailures + 1
    /\ UNCHANGED <<recordState, lease, held, attempts, backend, outcome,
                   cancelRequested, cancelAttempt, backendLosses>>

Next ==
    \/ \E e \in Effects :
        Dispatch(e) \/ Abort(e) \/ Cancel(e) \/ LoseBackend(e) \/ BackendCancel(e)
        \/ \E result \in {"Succeeded", "Failed"} : BackendComplete(e, result)
    \/ \E e \in Effects, w \in Workers :
        Claim(e, w) \/ Start(e, w) \/ Settle(e, w)
        \/ SettleCancelledBeforeStart(e, w) \/ SettleUnknown(e, w)
    \/ \E w \in Workers : WorkerCrash(w)

Fairness ==
    /\ \A e \in Effects :
        /\ WF_vars(BackendComplete(e, "Succeeded"))
        /\ WF_vars(BackendCancel(e))
    /\ \A e \in Effects, w \in Workers :
        /\ WF_vars(Claim(e, w))
        /\ WF_vars(Start(e, w))
        /\ WF_vars(Settle(e, w))
        /\ WF_vars(SettleCancelledBeforeStart(e, w))
        /\ WF_vars(SettleUnknown(e, w))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ recordState \in [Effects -> {"Missing", "Accepted", "Settled", "Aborted"}]
    /\ owner \in [Effects -> Workers \cup {NoWorker}]
    /\ lease \in [Effects -> 0..MaxLease]
    /\ held \in [Workers -> [Effects -> 0..MaxLease]]
    /\ attempts \in [Effects -> 0..MaxAttempts]
    /\ backend \in [Effects -> {"Missing", "Running", "Succeeded", "Failed", "Cancelled"}]
    /\ outcome \in [Effects -> {NoOutcome, "Aborted"} \cup TerminalOutcome]
    /\ cancelRequested \in [Effects -> BOOLEAN]
    /\ cancelAttempt \in [Effects -> 0..MaxAttempts]
    /\ workerFailures \in 0..MaxWorkerFailures
    /\ backendLosses \in 0..MaxBackendLosses

AbortInvariant ==
    \A e \in Effects :
        recordState[e] = "Aborted" =>
            /\ outcome[e] = "Aborted"
            /\ attempts[e] = 0
            /\ backend[e] = "Missing"
            /\ owner[e] = NoWorker

OutcomeInvariant ==
    \A e \in Effects :
        /\ recordState[e] \in {"Missing", "Accepted"} => outcome[e] = NoOutcome
        /\ recordState[e] = "Settled" => outcome[e] \in TerminalOutcome
        /\ outcome[e] = "Unknown" => attempts[e] > 0
        /\ outcome[e] = "Cancelled" => cancelRequested[e]

ReplayInvariant ==
    \A e \in Effects \ Replayable : attempts[e] <= 1

CancelInvariant ==
    \A e \in Effects : cancelRequested[e] => attempts[e] <= cancelAttempt[e]

LeaseInvariant ==
    \A e \in Effects :
        owner[e] # NoWorker => held[owner[e]][e] = lease[e]

LeaseUnique ==
    \A e \in Effects, w1, w2 \in Workers :
        held[w1][e] # 0 /\ held[w1][e] = held[w2][e] => w1 = w2

BackendAttemptInvariant ==
    \A e \in Effects : backend[e] # "Missing" => attempts[e] > 0

AcceptedSettles ==
    \A e \in Effects : recordState[e] = "Accepted" ~> recordState[e] = "Settled"

BackendSettles ==
    \A e \in Effects :
        backend[e] = "Running" ~> backend[e] \in TerminalBackend \cup {"Missing"}

TerminalStable ==
    \A e \in Effects :
        [][ recordState[e] \in {"Settled", "Aborted"}
            => /\ recordState[e]' = recordState[e]
               /\ outcome[e]' = outcome[e] ]_vars

=============================================================================
