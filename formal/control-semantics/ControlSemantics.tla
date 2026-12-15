---------------------------- MODULE ControlSemantics ---------------------------
(***************************************************************************
Client-independent Stop, Cancel, Resume and machine-termination semantics.

CancelTurn affects only its target Turn. StopSession affects every unfinished
Turn and rejects new Turns until ResumeSession. TerminateMachine is an
operational process stop and leaves effect state untouched. ClientDisconnect
has no protocol effect.

An effect may settle before or after cancellation. Its outcome is preserved;
a cancelling Turn finishes as Cancelled without rewriting that outcome. Resume
allows old cancellation cleanup to finish but never revives a terminal Turn.
***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Turns,
    Machines,
    MaxGeneration,
    MaxMachineStops

VARIABLES
    desired, generation,
    turnStatus, turnGen, cancelScope, stopCancelled,
    activeGen, currentTurn,
    effectState, effectOutcome, effectGen, cancelRequested,
    machineStops

vars == <<desired, generation, turnStatus, turnGen, cancelScope, stopCancelled,
          activeGen, currentTurn, effectState, effectOutcome, effectGen,
          cancelRequested, machineStops>>

NoID == 0
NoOutcome == "None"
PendingTurn == {"Active", "Cancelling"}
TerminalTurn == {"Succeeded", "Failed", "Cancelled"}
TerminalEffect == {"Settled", "Aborted"}
ActiveCurrent == {m \in Machines : activeGen[m] = generation /\ activeGen[m] # 0}
AllStopped == \A m \in Machines : activeGen[m] = 0
PendingWork == \E t \in Turns : turnStatus[t] \in PendingTurn

Init ==
    /\ desired = "Stopped"
    /\ generation = 0
    /\ turnStatus = [t \in Turns |-> "Absent"]
    /\ turnGen = [t \in Turns |-> 0]
    /\ cancelScope = {}
    /\ stopCancelled = {}
    /\ activeGen = [m \in Machines |-> 0]
    /\ currentTurn = [m \in Machines |-> NoID]
    /\ effectState = [t \in Turns |-> "Missing"]
    /\ effectOutcome = [t \in Turns |-> NoOutcome]
    /\ effectGen = [t \in Turns |-> 0]
    /\ cancelRequested = [t \in Turns |-> FALSE]
    /\ machineStops = 0

StartSession ==
    /\ desired = "Stopped"
    /\ generation < MaxGeneration
    /\ desired' = "Running"
    /\ generation' = generation + 1
    /\ UNCHANGED <<turnStatus, turnGen, cancelScope, stopCancelled, activeGen,
                   currentTurn, effectState, effectOutcome, effectGen,
                   cancelRequested, machineStops>>

ResumeSession == StartSession

StartTurn(t) ==
    /\ t \in Turns
    /\ desired = "Running"
    /\ turnStatus[t] = "Absent"
    /\ turnStatus' = [turnStatus EXCEPT ![t] = "Active"]
    /\ turnGen' = [turnGen EXCEPT ![t] = generation]
    /\ UNCHANGED <<desired, generation, cancelScope, stopCancelled, activeGen,
                   currentTurn, effectState, effectOutcome, effectGen,
                   cancelRequested, machineStops>>

CancelTurn(t) ==
    /\ t \in Turns
    /\ turnStatus[t] = "Active"
    /\ turnStatus' = [turnStatus EXCEPT ![t] = "Cancelling"]
    /\ cancelScope' = cancelScope \cup {t}
    /\ effectState' = IF effectState[t] = "Missing"
                      THEN [effectState EXCEPT ![t] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF effectState[t] = "Missing"
                        THEN [effectOutcome EXCEPT ![t] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF effectState[t] = "Accepted"
                          THEN [cancelRequested EXCEPT ![t] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<desired, generation, turnGen, stopCancelled, activeGen,
                   currentTurn, effectGen, machineStops>>

StopSession ==
    /\ desired = "Running"
    /\ generation < MaxGeneration
    /\ desired' = "Stopped"
    /\ generation' = generation + 1
    /\ turnStatus' = [t \in Turns |->
        IF turnStatus[t] = "Active" THEN "Cancelling" ELSE turnStatus[t]]
    /\ stopCancelled' = stopCancelled \cup {t \in Turns : turnStatus[t] \in PendingTurn}
    /\ effectState' = [t \in Turns |->
        IF turnStatus[t] \in PendingTurn /\ effectState[t] = "Missing"
        THEN "Aborted" ELSE effectState[t]]
    /\ effectOutcome' = [t \in Turns |->
        IF turnStatus[t] \in PendingTurn /\ effectState[t] = "Missing"
        THEN "Aborted" ELSE effectOutcome[t]]
    /\ cancelRequested' = [t \in Turns |->
        IF turnStatus[t] \in PendingTurn /\ effectState[t] = "Accepted"
        THEN TRUE ELSE cancelRequested[t]]
    /\ UNCHANGED <<turnGen, cancelScope, activeGen, currentTurn, effectGen, machineStops>>

AbortEffect(t) ==
    /\ t \in Turns
    /\ turnStatus[t] = "Active"
    /\ effectState[t] = "Missing"
    /\ effectState' = [effectState EXCEPT ![t] = "Aborted"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![t] = "Aborted"]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, activeGen, currentTurn, effectGen,
                   cancelRequested, machineStops>>

SettleEffect(t, result) ==
    /\ t \in Turns
    /\ effectState[t] = "Accepted"
    /\ result \in {"Succeeded", "Failed", "Cancelled", "Unknown"}
    /\ result # "Cancelled" \/ cancelRequested[t]
    /\ effectState' = [effectState EXCEPT ![t] = "Settled"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![t] = result]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, activeGen, currentTurn, effectGen,
                   cancelRequested, machineStops>>

StartMachine(m) ==
    /\ m \in Machines
    /\ desired = "Running"
    /\ PendingWork
    /\ activeGen[m] = 0
    /\ ActiveCurrent = {}
    /\ activeGen' = [activeGen EXCEPT ![m] = generation]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, currentTurn, effectState, effectOutcome,
                   effectGen, cancelRequested, machineStops>>

BeginTurn(m, t) ==
    /\ m \in Machines
    /\ t \in Turns
    /\ activeGen[m] = generation
    /\ currentTurn[m] = NoID
    /\ turnStatus[t] \in PendingTurn
    /\ currentTurn' = [currentTurn EXCEPT ![m] = t]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, activeGen, effectState, effectOutcome,
                   effectGen, cancelRequested, machineStops>>

DispatchEffect(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ currentTurn[m] # NoID
    /\ turnStatus[currentTurn[m]] = "Active"
    /\ turnGen[currentTurn[m]] = generation
    /\ effectState[currentTurn[m]] = "Missing"
    /\ effectState' = [effectState EXCEPT ![currentTurn[m]] = "Accepted"]
    /\ effectGen' = [effectGen EXCEPT ![currentTurn[m]] = generation]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, activeGen, currentTurn, effectOutcome,
                   cancelRequested, machineStops>>

FinishTurn(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ currentTurn[m] # NoID
    /\ effectState[currentTurn[m]] \in TerminalEffect
    /\ LET t == currentTurn[m] IN
        /\ turnStatus' = [turnStatus EXCEPT ![t] =
            IF turnStatus[t] = "Cancelling" THEN "Cancelled"
            ELSE IF effectOutcome[t] = "Succeeded" THEN "Succeeded"
            ELSE "Failed"]
        /\ currentTurn' = [currentTurn EXCEPT ![m] = NoID]
    /\ UNCHANGED <<desired, generation, turnGen, cancelScope, stopCancelled,
                   activeGen, effectState, effectOutcome, effectGen,
                   cancelRequested, machineStops>>

MachineCrash(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ machineStops < MaxMachineStops
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ currentTurn' = [currentTurn EXCEPT ![m] = NoID]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested>>

TerminateMachine(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ machineStops < MaxMachineStops
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ currentTurn' = [currentTurn EXCEPT ![m] = NoID]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested>>

StaleTerminate(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ activeGen[m] # generation
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ currentTurn' = [currentTurn EXCEPT ![m] = NoID]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, machineStops>>

IdleTerminate(m) ==
    /\ m \in Machines
    /\ desired = "Running"
    /\ activeGen[m] = generation
    /\ currentTurn[m] = NoID
    /\ ~PendingWork
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, currentTurn, effectState, effectOutcome,
                   effectGen, cancelRequested, machineStops>>

ClientDisconnect == UNCHANGED vars

Next ==
    \/ StartSession
    \/ StopSession
    \/ ClientDisconnect
    \/ \E t \in Turns :
        StartTurn(t) \/ CancelTurn(t) \/ AbortEffect(t)
        \/ \E result \in {"Succeeded", "Failed", "Cancelled", "Unknown"} : SettleEffect(t, result)
    \/ \E m \in Machines :
        StartMachine(m) \/ DispatchEffect(m) \/ FinishTurn(m)
        \/ MachineCrash(m) \/ TerminateMachine(m) \/ StaleTerminate(m) \/ IdleTerminate(m)
        \/ \E t \in Turns : BeginTurn(m, t)

Fairness ==
    /\ \A t \in Turns :
        /\ WF_vars(SettleEffect(t, "Succeeded"))
        /\ WF_vars(SettleEffect(t, "Cancelled"))
    /\ \A m \in Machines :
        /\ WF_vars(StartMachine(m))
        /\ WF_vars(DispatchEffect(m))
        /\ WF_vars(FinishTurn(m))
        /\ WF_vars(StaleTerminate(m))
        /\ \A t \in Turns : WF_vars(BeginTurn(m, t))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ desired \in {"Running", "Stopped"}
    /\ generation \in 0..MaxGeneration
    /\ turnStatus \in [Turns -> {"Absent", "Active", "Cancelling"} \cup TerminalTurn]
    /\ turnGen \in [Turns -> 0..MaxGeneration]
    /\ activeGen \in [Machines -> 0..MaxGeneration]
    /\ currentTurn \in [Machines -> Turns \cup {NoID}]
    /\ effectState \in [Turns -> {"Missing", "Accepted"} \cup TerminalEffect]
    /\ effectOutcome \in [Turns -> {NoOutcome, "Aborted", "Succeeded", "Failed", "Cancelled", "Unknown"}]
    /\ effectGen \in [Turns -> 0..MaxGeneration]
    /\ cancelRequested \in [Turns -> BOOLEAN]
    /\ machineStops \in 0..MaxMachineStops

SingleCurrentMachine == desired = "Running" => Cardinality(ActiveCurrent) <= 1
StoppedHasNoCurrentMachine == desired = "Stopped" => ActiveCurrent = {}

EffectInvariant ==
    \A t \in Turns :
        /\ effectState[t] = "Aborted" => effectOutcome[t] = "Aborted"
        /\ effectState[t] \in {"Accepted", "Settled"} => effectGen[t] = turnGen[t]
        /\ effectOutcome[t] = "Cancelled" => cancelRequested[t]
        /\ cancelRequested[t] => turnStatus[t] \in {"Cancelling", "Cancelled"}
        /\ turnStatus[t] \in {"Cancelling", "Cancelled"} => effectState[t] # "Missing"

TurnInvariant ==
    \A t \in Turns :
        /\ turnStatus[t] = "Succeeded" => effectOutcome[t] = "Succeeded"
        /\ turnStatus[t] = "Failed" => effectOutcome[t] \in {"Failed", "Unknown", "Aborted"}
        /\ turnStatus[t] = "Cancelled" => t \in cancelScope \/ t \in stopCancelled

NoNewTurnWhileStopped ==
    desired = "Stopped" => \A t \in Turns : turnGen[t] = 0 \/ turnGen[t] # generation

CurrentReferencesPending ==
    \A m \in Machines :
        activeGen[m] = generation /\ currentTurn[m] # NoID
        => turnStatus[currentTurn[m]] \in PendingTurn

AcceptedEffectSettles ==
    \A t \in Turns : effectState[t] = "Accepted" ~> effectState[t] = "Settled"

RunningTurnsFinishOrStop ==
    \A t \in Turns :
        (turnStatus[t] \in PendingTurn /\ desired = "Running")
        ~> (turnStatus[t] \in TerminalTurn \/ desired = "Stopped")

StopSettles ==
    \A g \in 1..MaxGeneration :
        (desired = "Stopped" /\ generation = g) ~> (AllStopped \/ generation > g)

TerminalStable ==
    \A t \in Turns :
        [][ /\ (effectState[t] \in TerminalEffect
                => /\ effectState[t]' = effectState[t]
                   /\ effectOutcome[t]' = effectOutcome[t])
            /\ (turnStatus[t] \in TerminalTurn => turnStatus[t]' = turnStatus[t]) ]_vars

=============================================================================
