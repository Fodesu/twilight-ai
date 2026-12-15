---------------------------- MODULE SessionIsolation ---------------------------
(***************************************************************************
Cross-Session isolation for control, execution and query state.

Each Session has at most one Turn in this model. Machines are assigned to a
Session and generation. CancelTurn and StopSession update only their target
Session. ResumeSession changes only that Session's generation. TerminateMachine
changes process ownership without changing any effect. Events and projections
carry their owning Session explicitly.
***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Sessions,
    Machines,
    MaxGeneration,
    MaxMachineStops,
    MaxProjectionFailures

VARIABLES
    desired, generation, turnStatus, turnGen, cancelScope, stopCancelled,
    machineSession, activeGen,
    effectState, effectOutcome, effectGen, cancelRequested,
    eventOwner, projectionOwner,
    machineStops, projectionFailures

vars == <<desired, generation, turnStatus, turnGen, cancelScope, stopCancelled,
          machineSession, activeGen, effectState, effectOutcome, effectGen,
          cancelRequested, eventOwner, projectionOwner, machineStops,
          projectionFailures>>

NoID == 0
NoOutcome == "None"
PendingTurn == {"Active", "Cancelling"}
TerminalTurn == {"Succeeded", "Failed", "Cancelled"}
TerminalEffect == {"Settled", "Aborted"}
PendingWork(s) == turnStatus[s] \in PendingTurn
ActiveCurrent(s) ==
    {m \in Machines : machineSession[m] = s /\ activeGen[m] = generation[s] /\ activeGen[m] # 0}
AllStopped(s) == \A m \in Machines : machineSession[m] # s
FailureBudget == machineStops + projectionFailures <= 1

Init ==
    /\ desired = [s \in Sessions |-> "Stopped"]
    /\ generation = [s \in Sessions |-> 0]
    /\ turnStatus = [s \in Sessions |-> "Absent"]
    /\ turnGen = [s \in Sessions |-> 0]
    /\ cancelScope = {}
    /\ stopCancelled = {}
    /\ machineSession = [m \in Machines |-> NoID]
    /\ activeGen = [m \in Machines |-> 0]
    /\ effectState = [s \in Sessions |-> "Missing"]
    /\ effectOutcome = [s \in Sessions |-> NoOutcome]
    /\ effectGen = [s \in Sessions |-> 0]
    /\ cancelRequested = [s \in Sessions |-> FALSE]
    /\ eventOwner = [s \in Sessions |-> NoID]
    /\ projectionOwner = [s \in Sessions |-> NoID]
    /\ machineStops = 0
    /\ projectionFailures = 0

ResumeSession(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Stopped"
    /\ generation[s] < MaxGeneration
    /\ desired' = [desired EXCEPT ![s] = "Running"]
    /\ generation' = [generation EXCEPT ![s] = generation[s] + 1]
    /\ UNCHANGED <<turnStatus, turnGen, cancelScope, stopCancelled, machineSession,
                   activeGen, effectState, effectOutcome, effectGen, cancelRequested,
                   eventOwner, projectionOwner, machineStops, projectionFailures>>

StartSession(s) == ResumeSession(s)

StartTurn(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "Absent"
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Active"]
    /\ turnGen' = [turnGen EXCEPT ![s] = generation[s]]
    /\ UNCHANGED <<desired, generation, cancelScope, stopCancelled, machineSession,
                   activeGen, effectState, effectOutcome, effectGen, cancelRequested,
                   eventOwner, projectionOwner, machineStops, projectionFailures>>

CancelTurn(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] = "Active"
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Cancelling"]
    /\ cancelScope' = cancelScope \cup {s}
    /\ effectState' = IF effectState[s] = "Missing"
                      THEN [effectState EXCEPT ![s] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF effectState[s] = "Missing"
                        THEN [effectOutcome EXCEPT ![s] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF effectState[s] = "Accepted"
                          THEN [cancelRequested EXCEPT ![s] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<desired, generation, turnGen, stopCancelled, machineSession,
                   activeGen, effectGen, eventOwner, projectionOwner,
                   machineStops, projectionFailures>>

StopSession(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ generation[s] < MaxGeneration
    /\ desired' = [desired EXCEPT ![s] = "Stopped"]
    /\ generation' = [generation EXCEPT ![s] = generation[s] + 1]
    /\ turnStatus' = [turnStatus EXCEPT ![s] =
        IF turnStatus[s] = "Active" THEN "Cancelling" ELSE turnStatus[s]]
    /\ stopCancelled' = stopCancelled \cup (IF turnStatus[s] \in PendingTurn THEN {s} ELSE {})
    /\ effectState' = IF turnStatus[s] \in PendingTurn /\ effectState[s] = "Missing"
                      THEN [effectState EXCEPT ![s] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF turnStatus[s] \in PendingTurn /\ effectState[s] = "Missing"
                        THEN [effectOutcome EXCEPT ![s] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF turnStatus[s] \in PendingTurn /\ effectState[s] = "Accepted"
                          THEN [cancelRequested EXCEPT ![s] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<turnGen, cancelScope, machineSession, activeGen, effectGen,
                   eventOwner, projectionOwner, machineStops, projectionFailures>>

SettleEffect(s, result) ==
    /\ s \in Sessions
    /\ effectState[s] = "Accepted"
    /\ result \in {"Succeeded", "Failed", "Cancelled", "Unknown"}
    /\ result # "Cancelled" \/ cancelRequested[s]
    /\ effectState' = [effectState EXCEPT ![s] = "Settled"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = result]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, machineSession, activeGen, effectGen,
                   cancelRequested, eventOwner, projectionOwner,
                   machineStops, projectionFailures>>

StartMachine(m, s) ==
    /\ m \in Machines
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ PendingWork(s)
    /\ machineSession[m] = NoID
    /\ ActiveCurrent(s) = {}
    /\ machineSession' = [machineSession EXCEPT ![m] = s]
    /\ activeGen' = [activeGen EXCEPT ![m] = generation[s]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, eventOwner, projectionOwner,
                   machineStops, projectionFailures>>

DispatchEffect(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ activeGen[m] = generation[machineSession[m]]
    /\ turnStatus[machineSession[m]] = "Active"
    /\ turnGen[machineSession[m]] = activeGen[m]
    /\ effectState[machineSession[m]] = "Missing"
    /\ effectState' = [effectState EXCEPT ![machineSession[m]] = "Accepted"]
    /\ effectGen' = [effectGen EXCEPT ![machineSession[m]] = activeGen[m]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, machineSession, activeGen, effectOutcome,
                   cancelRequested, eventOwner, projectionOwner,
                   machineStops, projectionFailures>>

FinishTurn(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ activeGen[m] = generation[machineSession[m]]
    /\ turnStatus[machineSession[m]] \in PendingTurn
    /\ effectState[machineSession[m]] \in TerminalEffect
    /\ LET s == machineSession[m] IN
        /\ turnStatus' = [turnStatus EXCEPT ![s] =
            IF turnStatus[s] = "Cancelling" THEN "Cancelled"
            ELSE IF effectOutcome[s] = "Succeeded" THEN "Succeeded"
            ELSE "Failed"]
        /\ eventOwner' = [eventOwner EXCEPT ![s] = s]
    /\ UNCHANGED <<desired, generation, turnGen, cancelScope, stopCancelled,
                   machineSession, activeGen, effectState, effectOutcome,
                   effectGen, cancelRequested, projectionOwner,
                   machineStops, projectionFailures>>

MachineCrash(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ machineStops < MaxMachineStops
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, eventOwner, projectionOwner, projectionFailures>>

TerminateMachine(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ machineStops < MaxMachineStops
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, eventOwner, projectionOwner, projectionFailures>>

StaleTerminate(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ activeGen[m] # generation[machineSession[m]]
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, eventOwner, projectionOwner,
                   machineStops, projectionFailures>>

IdleTerminate(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ desired[machineSession[m]] = "Running"
    /\ activeGen[m] = generation[machineSession[m]]
    /\ ~PendingWork(machineSession[m])
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, eventOwner, projectionOwner,
                   machineStops, projectionFailures>>

ProjectNext(s) ==
    /\ s \in Sessions
    /\ eventOwner[s] # NoID
    /\ projectionOwner[s] = NoID
    /\ projectionOwner' = [projectionOwner EXCEPT ![s] = eventOwner[s]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, machineSession, activeGen, effectState,
                   effectOutcome, effectGen, cancelRequested, eventOwner,
                   machineStops, projectionFailures>>

ProjectionCrash(s) ==
    /\ s \in Sessions
    /\ projectionFailures < MaxProjectionFailures
    /\ projectionOwner' = [projectionOwner EXCEPT ![s] = NoID]
    /\ projectionFailures' = projectionFailures + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, cancelScope,
                   stopCancelled, machineSession, activeGen, effectState,
                   effectOutcome, effectGen, cancelRequested, eventOwner, machineStops>>

ClientDisconnect(s) == s \in Sessions /\ UNCHANGED vars

Next ==
    \/ \E s \in Sessions :
        ResumeSession(s) \/ StartTurn(s) \/ CancelTurn(s) \/ StopSession(s)
        \/ ProjectNext(s) \/ ProjectionCrash(s) \/ ClientDisconnect(s)
        \/ \E result \in {"Succeeded", "Failed", "Cancelled", "Unknown"} : SettleEffect(s, result)
    \/ \E m \in Machines :
        DispatchEffect(m) \/ FinishTurn(m) \/ MachineCrash(m) \/ TerminateMachine(m)
        \/ StaleTerminate(m) \/ IdleTerminate(m)
        \/ \E s \in Sessions : StartMachine(m, s)

Fairness ==
    /\ \A s \in Sessions :
        /\ WF_vars(SettleEffect(s, "Succeeded"))
        /\ WF_vars(SettleEffect(s, "Cancelled"))
        /\ WF_vars(ProjectNext(s))
    /\ \A m \in Machines :
        /\ WF_vars(DispatchEffect(m))
        /\ WF_vars(FinishTurn(m))
        /\ WF_vars(StaleTerminate(m))
        /\ \A s \in Sessions : WF_vars(StartMachine(m, s))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ desired \in [Sessions -> {"Running", "Stopped"}]
    /\ generation \in [Sessions -> 0..MaxGeneration]
    /\ turnStatus \in [Sessions -> {"Absent", "Active", "Cancelling"} \cup TerminalTurn]
    /\ turnGen \in [Sessions -> 0..MaxGeneration]
    /\ machineSession \in [Machines -> Sessions \cup {NoID}]
    /\ activeGen \in [Machines -> 0..MaxGeneration]
    /\ effectState \in [Sessions -> {"Missing", "Accepted"} \cup TerminalEffect]
    /\ effectOutcome \in [Sessions -> {NoOutcome, "Aborted", "Succeeded", "Failed", "Cancelled", "Unknown"}]
    /\ effectGen \in [Sessions -> 0..MaxGeneration]
    /\ cancelRequested \in [Sessions -> BOOLEAN]
    /\ eventOwner \in [Sessions -> Sessions \cup {NoID}]
    /\ projectionOwner \in [Sessions -> Sessions \cup {NoID}]
    /\ machineStops \in 0..MaxMachineStops
    /\ projectionFailures \in 0..MaxProjectionFailures

SingleCurrentMachinePerSession ==
    \A s \in Sessions : Cardinality(ActiveCurrent(s)) <= 1

StoppedHasNoCurrentMachine ==
    \A s \in Sessions : desired[s] = "Stopped" => ActiveCurrent(s) = {}

NoNewTurnWhileStopped ==
    \A s \in Sessions :
        desired[s] = "Stopped" => turnGen[s] = 0 \/ turnGen[s] # generation[s]

MachineOwnershipInvariant ==
    \A m \in Machines : (machineSession[m] = NoID) <=> (activeGen[m] = 0)

EffectInvariant ==
    \A s \in Sessions :
        /\ effectState[s] = "Aborted" => effectOutcome[s] = "Aborted"
        /\ effectState[s] \in {"Accepted", "Settled"} => effectGen[s] = turnGen[s]
        /\ effectOutcome[s] = "Cancelled" => cancelRequested[s]
        /\ cancelRequested[s] => turnStatus[s] \in {"Cancelling", "Cancelled"}
        /\ turnStatus[s] \in {"Cancelling", "Cancelled"} => effectState[s] # "Missing"

TurnInvariant ==
    \A s \in Sessions :
        /\ turnStatus[s] = "Succeeded" => effectOutcome[s] = "Succeeded"
        /\ turnStatus[s] = "Failed" => effectOutcome[s] \in {"Failed", "Unknown", "Aborted"}
        /\ turnStatus[s] = "Cancelled" => s \in cancelScope \/ s \in stopCancelled

EventIsolationInvariant ==
    \A s \in Sessions :
        /\ eventOwner[s] \in {NoID, s}
        /\ projectionOwner[s] \in {NoID, s}
        /\ projectionOwner[s] # NoID => eventOwner[s] = s

AcceptedEffectSettles ==
    \A s \in Sessions : effectState[s] = "Accepted" ~> effectState[s] = "Settled"

RunningTurnsFinishOrStop ==
    \A s \in Sessions :
        (turnStatus[s] \in PendingTurn /\ desired[s] = "Running")
        ~> (turnStatus[s] \in TerminalTurn \/ desired[s] = "Stopped")

StopSettles ==
    \A s \in Sessions, g \in 1..MaxGeneration :
        (desired[s] = "Stopped" /\ generation[s] = g)
        ~> (AllStopped(s) \/ generation[s] > g)

EventProjects ==
    \A s \in Sessions : eventOwner[s] # NoID ~> projectionOwner[s] = eventOwner[s]

TerminalStable ==
    \A s \in Sessions :
        [][ /\ (effectState[s] \in TerminalEffect
                => /\ effectState[s]' = effectState[s]
                   /\ effectOutcome[s]' = effectOutcome[s])
            /\ (turnStatus[s] \in TerminalTurn => turnStatus[s]' = turnStatus[s]) ]_vars

=============================================================================
