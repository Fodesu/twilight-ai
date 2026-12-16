---------------------------- MODULE SuspendControl ---------------------------
(***************************************************************************
Durable suspend for approval and ask_user.

A Pending wait blocks dispatch but never requires a live machine. Answer,
Reject, Cancel, Stop and Expire are control-plane actions that can wake a new
machine. Operational termination and crashes leave wait state untouched.
Turn identity is monotonic, so a delayed response cannot resolve a later Turn.
***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Sessions,
    Machines,
    MaxGeneration,
    MaxTurns,
    MaxMachineStops

VARIABLES
    desired, generation, turnStatus, turnGen, turnID,
    waitKind, waitStatus, waitID, waitTurn, waitGen,
    machineSession, activeGen,
    effectState, effectOutcome, effectGen, effectTurn, cancelRequested,
    machineStops

vars == <<desired, generation, turnStatus, turnGen, turnID, waitKind, waitStatus,
          waitID, waitTurn, waitGen, machineSession, activeGen, effectState,
          effectOutcome, effectGen, effectTurn, cancelRequested, machineStops>>

NoID == 0
NoOutcome == "None"
PendingTurn == {"Running", "WaitingForUser", "Cancelling"}
TerminalTurn == {"Succeeded", "Failed", "Cancelled"}
TerminalEffect == {"Settled", "Aborted"}
PendingWork(s) ==
    \/ turnStatus[s] = "Running"
    \/ turnStatus[s] = "Cancelling"
    \/ turnStatus[s] = "WaitingForUser" /\ waitStatus[s] # "Pending"
ActiveCurrent(s) ==
    {m \in Machines : machineSession[m] = s /\ activeGen[m] = generation[s] /\ activeGen[m] # 0}
AllStopped(s) == \A m \in Machines : machineSession[m] # s

Init ==
    /\ desired = [s \in Sessions |-> "Stopped"]
    /\ generation = [s \in Sessions |-> 0]
    /\ turnStatus = [s \in Sessions |-> "Absent"]
    /\ turnGen = [s \in Sessions |-> 0]
    /\ turnID = [s \in Sessions |-> 0]
    /\ waitKind = [s \in Sessions |-> "none"]
    /\ waitStatus = [s \in Sessions |-> "none"]
    /\ waitID = [s \in Sessions |-> 0]
    /\ waitTurn = [s \in Sessions |-> 0]
    /\ waitGen = [s \in Sessions |-> 0]
    /\ machineSession = [m \in Machines |-> NoID]
    /\ activeGen = [m \in Machines |-> 0]
    /\ effectState = [s \in Sessions |-> "Missing"]
    /\ effectOutcome = [s \in Sessions |-> NoOutcome]
    /\ effectGen = [s \in Sessions |-> 0]
    /\ effectTurn = [s \in Sessions |-> 0]
    /\ cancelRequested = [s \in Sessions |-> FALSE]
    /\ machineStops = 0

ResumeSession(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Stopped"
    /\ generation[s] < MaxGeneration
    /\ desired' = [desired EXCEPT ![s] = "Running"]
    /\ generation' = [generation EXCEPT ![s] = generation[s] + 1]
    /\ UNCHANGED <<turnStatus, turnGen, turnID, waitKind, waitStatus, waitID,
                   waitTurn, waitGen, machineSession, activeGen, effectState,
                   effectOutcome, effectGen, effectTurn, cancelRequested, machineStops>>

StartSession(s) == ResumeSession(s)

StartTurn(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ turnStatus[s] \in {"Absent"} \cup TerminalTurn
    /\ turnID[s] < MaxTurns
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Running"]
    /\ turnGen' = [turnGen EXCEPT ![s] = generation[s]]
    /\ turnID' = [turnID EXCEPT ![s] = turnID[s] + 1]
    /\ waitKind' = [waitKind EXCEPT ![s] = "none"]
    /\ waitStatus' = [waitStatus EXCEPT ![s] = "none"]
    /\ waitTurn' = [waitTurn EXCEPT ![s] = 0]
    /\ waitGen' = [waitGen EXCEPT ![s] = 0]
    /\ effectState' = [effectState EXCEPT ![s] = "Missing"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = NoOutcome]
    /\ effectGen' = [effectGen EXCEPT ![s] = 0]
    /\ effectTurn' = [effectTurn EXCEPT ![s] = 0]
    /\ cancelRequested' = [cancelRequested EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<desired, generation, waitID, machineSession, activeGen, machineStops>>

CreateWait(s, kind) ==
    /\ s \in Sessions
    /\ kind \in {"approval", "question"}
    /\ turnStatus[s] = "Running"
    /\ effectState[s] = "Missing"
    /\ waitStatus[s] = "none"
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "WaitingForUser"]
    /\ waitKind' = [waitKind EXCEPT ![s] = kind]
    /\ waitStatus' = [waitStatus EXCEPT ![s] = "Pending"]
    /\ waitID' = [waitID EXCEPT ![s] = waitID[s] + 1]
    /\ waitTurn' = [waitTurn EXCEPT ![s] = turnID[s]]
    /\ waitGen' = [waitGen EXCEPT ![s] = turnGen[s]]
    /\ UNCHANGED <<desired, generation, turnGen, turnID, machineSession, activeGen,
                   effectState, effectOutcome, effectGen, effectTurn, cancelRequested,
                   machineStops>>

RespondWait(s, id) ==
    /\ s \in Sessions
    /\ id \in 1..MaxTurns
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "WaitingForUser"
    /\ waitStatus[s] = "Pending"
    /\ waitID[s] = id
    /\ waitTurn[s] = turnID[s]
    /\ waitGen[s] = generation[s]
    /\ waitStatus' = [waitStatus EXCEPT ![s] = "Answered"]
    /\ effectState' = IF waitKind[s] = "question"
                      THEN [effectState EXCEPT ![s] = "Settled"] ELSE effectState
    /\ effectOutcome' = IF waitKind[s] = "question"
                        THEN [effectOutcome EXCEPT ![s] = "Answered"] ELSE effectOutcome
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind, waitID,
                   waitTurn, waitGen, machineSession, activeGen, effectGen,
                   effectTurn, cancelRequested, machineStops>>

RejectWait(s, id) ==
    /\ s \in Sessions
    /\ id \in 1..MaxTurns
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "WaitingForUser"
    /\ waitStatus[s] = "Pending"
    /\ waitID[s] = id
    /\ waitTurn[s] = turnID[s]
    /\ waitGen[s] = generation[s]
    /\ waitStatus' = [waitStatus EXCEPT ![s] = "Rejected"]
    /\ effectState' = [effectState EXCEPT ![s] = "Aborted"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = "Rejected"]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind, waitID,
                   waitTurn, waitGen, machineSession, activeGen, effectGen,
                   effectTurn, cancelRequested, machineStops>>

DispatchApproved(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "WaitingForUser"
    /\ waitKind[s] = "approval"
    /\ waitStatus[s] = "Answered"
    /\ waitTurn[s] = turnID[s]
    /\ waitGen[s] = generation[s]
    /\ effectState[s] = "Missing"
    /\ effectState' = [effectState EXCEPT ![s] = "Accepted"]
    /\ effectGen' = [effectGen EXCEPT ![s] = generation[s]]
    /\ effectTurn' = [effectTurn EXCEPT ![s] = turnID[s]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, machineSession, activeGen,
                   effectOutcome, cancelRequested, machineStops>>

SettleEffect(s, result) ==
    /\ s \in Sessions
    /\ effectState[s] = "Accepted"
    /\ result \in {"Succeeded", "Failed", "Cancelled", "Unknown"}
    /\ result # "Cancelled" \/ cancelRequested[s]
    /\ effectState' = [effectState EXCEPT ![s] = "Settled"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = result]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, machineSession, activeGen,
                   effectGen, effectTurn, cancelRequested, machineStops>>

FinishTurn(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] \in {"Running", "WaitingForUser", "Cancelling"}
    /\ \/ turnStatus[s] = "Cancelling" /\ effectState[s] \in TerminalEffect
       \/ waitStatus[s] \in {"Rejected", "Withdrawn", "Expired"}
       \/ effectState[s] = "Settled"
    /\ turnStatus' = [turnStatus EXCEPT ![s] =
        IF turnStatus[s] = "Cancelling" \/ waitStatus[s] = "Withdrawn" THEN "Cancelled"
        ELSE IF waitStatus[s] = "Expired" THEN "Failed"
        ELSE IF waitStatus[s] = "Rejected" THEN "Failed"
        ELSE IF effectOutcome[s] \in {"Succeeded", "Answered"} THEN "Succeeded"
        ELSE "Failed"]
    /\ UNCHANGED <<desired, generation, turnGen, turnID, waitKind, waitStatus,
                   waitID, waitTurn, waitGen, machineSession, activeGen, effectState,
                   effectOutcome, effectGen, effectTurn, cancelRequested, machineStops>>

CancelTurn(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] \in {"Running", "WaitingForUser"}
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Cancelling"]
    /\ waitStatus' = IF waitStatus[s] = "Pending"
                     THEN [waitStatus EXCEPT ![s] = "Withdrawn"] ELSE waitStatus
    /\ effectState' = IF effectState[s] = "Missing"
                      THEN [effectState EXCEPT ![s] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF effectState[s] = "Missing"
                        THEN [effectOutcome EXCEPT ![s] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF effectState[s] = "Accepted"
                          THEN [cancelRequested EXCEPT ![s] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<desired, generation, turnGen, turnID, waitKind, waitID, waitTurn,
                   waitGen, machineSession, activeGen, effectGen, effectTurn, machineStops>>

StopSession(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ generation[s] < MaxGeneration
    /\ desired' = [desired EXCEPT ![s] = "Stopped"]
    /\ generation' = [generation EXCEPT ![s] = generation[s] + 1]
    /\ turnStatus' = [turnStatus EXCEPT ![s] =
        IF turnStatus[s] \in {"Running", "WaitingForUser"} THEN "Cancelling" ELSE turnStatus[s]]
    /\ waitStatus' = IF turnStatus[s] = "WaitingForUser" /\ waitStatus[s] = "Pending"
                     THEN [waitStatus EXCEPT ![s] = "Withdrawn"] ELSE waitStatus
    /\ effectState' = IF turnStatus[s] \in {"Running", "WaitingForUser"} /\ effectState[s] = "Missing"
                      THEN [effectState EXCEPT ![s] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF turnStatus[s] \in {"Running", "WaitingForUser"} /\ effectState[s] = "Missing"
                        THEN [effectOutcome EXCEPT ![s] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF turnStatus[s] \in {"Running", "WaitingForUser"} /\ effectState[s] = "Accepted"
                          THEN [cancelRequested EXCEPT ![s] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<turnGen, turnID, waitKind, waitID, waitTurn, waitGen, machineSession,
                   activeGen, effectGen, effectTurn, machineStops>>

ExpireWait(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] = "WaitingForUser"
    /\ waitStatus[s] = "Pending"
    /\ waitStatus' = [waitStatus EXCEPT ![s] = "Expired"]
    /\ effectState' = [effectState EXCEPT ![s] = "Aborted"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = "Unknown"]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitID, waitTurn, waitGen, machineSession, activeGen, effectGen,
                   effectTurn, cancelRequested, machineStops>>

StartMachine(m, s) ==
    /\ m \in Machines
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ PendingWork(s)
    /\ machineSession[m] = NoID
    /\ ActiveCurrent(s) = {}
    /\ machineSession' = [machineSession EXCEPT ![m] = s]
    /\ activeGen' = [activeGen EXCEPT ![m] = generation[s]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, effectState, effectOutcome,
                   effectGen, effectTurn, cancelRequested, machineStops>>

MachineCrash(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ machineStops < MaxMachineStops
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, effectState, effectOutcome,
                   effectGen, effectTurn, cancelRequested>>

TerminateMachine(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ machineStops < MaxMachineStops
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, effectState, effectOutcome,
                   effectGen, effectTurn, cancelRequested>>

StaleTerminate(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ activeGen[m] # generation[machineSession[m]]
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, effectState, effectOutcome,
                   effectGen, effectTurn, cancelRequested, machineStops>>

IdleTerminate(m) ==
    /\ m \in Machines
    /\ machineSession[m] # NoID
    /\ desired[machineSession[m]] = "Running"
    /\ activeGen[m] = generation[machineSession[m]]
    /\ turnStatus[machineSession[m]] \in TerminalTurn
       \/ waitStatus[machineSession[m]] = "Pending"
    /\ machineSession' = [machineSession EXCEPT ![m] = NoID]
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, waitKind,
                   waitStatus, waitID, waitTurn, waitGen, effectState, effectOutcome,
                   effectGen, effectTurn, cancelRequested, machineStops>>

ClientDisconnect(s) == s \in Sessions /\ UNCHANGED vars

Next ==
    \/ \E s \in Sessions :
        ResumeSession(s) \/ StartTurn(s) \/ RespondWait(s, waitID[s]) \/ RejectWait(s, waitID[s])
        \/ DispatchApproved(s) \/ FinishTurn(s) \/ CancelTurn(s) \/ StopSession(s)
        \/ ExpireWait(s) \/ ClientDisconnect(s)
        \/ \E kind \in {"approval", "question"} : CreateWait(s, kind)
        \/ \E result \in {"Succeeded", "Failed", "Cancelled", "Unknown"} : SettleEffect(s, result)
    \/ \E m \in Machines :
        MachineCrash(m) \/ TerminateMachine(m) \/ StaleTerminate(m) \/ IdleTerminate(m)
        \/ \E s \in Sessions : StartMachine(m, s)

Fairness ==
    /\ \A s \in Sessions :
        /\ WF_vars(StartTurn(s))
        /\ WF_vars(CreateWait(s, "approval"))
        /\ WF_vars(CreateWait(s, "question"))
        /\ WF_vars(RespondWait(s, waitID[s]))
        /\ WF_vars(RejectWait(s, waitID[s]))
        /\ WF_vars(DispatchApproved(s))
        /\ WF_vars(FinishTurn(s))
        /\ WF_vars(SettleEffect(s, "Succeeded"))
        /\ WF_vars(SettleEffect(s, "Cancelled"))
    /\ \A m \in Machines :
        /\ WF_vars(StaleTerminate(m))
        /\ \A s \in Sessions : WF_vars(StartMachine(m, s))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ desired \in [Sessions -> {"Running", "Stopped"}]
    /\ generation \in [Sessions -> 0..MaxGeneration]
    /\ turnStatus \in [Sessions -> {"Absent", "Running", "WaitingForUser", "Cancelling"} \cup TerminalTurn]
    /\ turnGen \in [Sessions -> 0..MaxGeneration]
    /\ turnID \in [Sessions -> 0..MaxTurns]
    /\ waitKind \in [Sessions -> {"none", "approval", "question"}]
    /\ waitStatus \in [Sessions -> {"none", "Pending", "Answered", "Rejected", "Withdrawn", "Expired"}]
    /\ waitID \in [Sessions -> 0..MaxTurns]
    /\ waitTurn \in [Sessions -> 0..MaxTurns]
    /\ waitGen \in [Sessions -> 0..MaxGeneration]
    /\ machineSession \in [Machines -> Sessions \cup {NoID}]
    /\ activeGen \in [Machines -> 0..MaxGeneration]
    /\ effectState \in [Sessions -> {"Missing", "Accepted"} \cup TerminalEffect]
    /\ effectOutcome \in [Sessions -> {NoOutcome, "Answered", "Rejected", "Aborted", "Succeeded", "Failed", "Cancelled", "Unknown"}]
    /\ effectGen \in [Sessions -> 0..MaxGeneration]
    /\ effectTurn \in [Sessions -> 0..MaxTurns]
    /\ cancelRequested \in [Sessions -> BOOLEAN]
    /\ machineStops \in 0..MaxMachineStops

SingleCurrentMachinePerSession ==
    \A s \in Sessions : Cardinality(ActiveCurrent(s)) <= 1

StoppedHasNoCurrentMachine ==
    \A s \in Sessions : desired[s] = "Stopped" => ActiveCurrent(s) = {}

NoNewTurnWhileStopped ==
    \A s \in Sessions : desired[s] = "Stopped" => turnGen[s] = 0 \/ turnGen[s] # generation[s]

MachineOwnershipInvariant ==
    \A m \in Machines : (machineSession[m] = NoID) <=> (activeGen[m] = 0)

SuspendInvariant ==
    \A s \in Sessions :
        waitStatus[s] = "Pending" =>
            /\ turnStatus[s] = "WaitingForUser"
            /\ effectState[s] = "Missing"
            /\ waitTurn[s] = turnID[s]
            /\ waitGen[s] = turnGen[s]
            /\ waitKind[s] \in {"approval", "question"}

EffectInvariant ==
    \A s \in Sessions :
        /\ waitStatus[s] \in {"Rejected", "Withdrawn", "Expired"} => effectState[s] # "Accepted"
        /\ effectState[s] \in {"Accepted", "Settled"} /\ effectTurn[s] # NoID =>
            /\ waitStatus[s] = "Answered"
            /\ waitTurn[s] = turnID[s]
            /\ effectTurn[s] = turnID[s]
            /\ effectGen[s] = turnGen[s]
        /\ effectOutcome[s] = "Cancelled" => cancelRequested[s]
        /\ cancelRequested[s] => turnStatus[s] \in {"Cancelling", "Cancelled"}

TurnInvariant ==
    \A s \in Sessions :
        /\ turnStatus[s] = "Succeeded" => effectOutcome[s] \in {"Succeeded", "Answered"}
        /\ turnStatus[s] = "Failed" => effectOutcome[s] \in {"Failed", "Unknown", "Aborted", "Rejected"}

AcceptedEffectSettles ==
    \A s \in Sessions : effectState[s] = "Accepted" ~> effectState[s] = "Settled"

PendingWaitResolvesOrStops ==
    \A s \in Sessions :
        (waitStatus[s] = "Pending" /\ desired[s] = "Running")
        ~> (waitStatus[s] \in {"Answered", "Rejected", "Withdrawn", "Expired"} \/ desired[s] = "Stopped")

RunningTurnsFinishOrStop ==
    \A s \in Sessions :
        (turnStatus[s] \in PendingTurn /\ desired[s] = "Running")
        ~> (turnStatus[s] \in TerminalTurn \/ desired[s] = "Stopped")

StopSettles ==
    \A s \in Sessions, g \in 1..MaxGeneration :
        (desired[s] = "Stopped" /\ generation[s] = g) ~> (AllStopped(s) \/ generation[s] > g)

TerminalStable ==
    \A s \in Sessions :
        [][ /\ (effectState[s] \in TerminalEffect
                => /\ effectState[s]' = effectState[s]
                   /\ effectOutcome[s]' = effectOutcome[s]
                   \/ turnID[s]' # turnID[s])
            /\ (turnStatus[s] \in TerminalTurn
                => turnStatus[s]' = turnStatus[s] \/ turnID[s]' # turnID[s]) ]_vars

=============================================================================
