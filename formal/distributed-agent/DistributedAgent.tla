---------------------------- MODULE DistributedAgent ---------------------------
(***************************************************************************
End-to-end CQRS agent correctness for one Session.

This composition model keeps only cross-component state. Executor leases,
physical attempts and replay mechanics are verified in EffectExecution.tla;
machine progress rules are verified in AgentMachine.tla; duplicate command
handling is verified in CommandOutbox.tla.

Submit creates a command and its outbox row atomically. Outbox messages are
wake hints only; scanning can start a machine without them. The machine reads
the durable command order, requests an effect, waits for a stable outcome and
then appends the domain event. Query projection replays that event log.

StopSession fences the machine generation, aborts unaccepted effects and
requests cancellation of accepted effects. CancelTurn applies the same rules
only to its target command. ResumeSession explicitly opens a new generation;
Submit requires a running Session. TerminateMachine stops only the process and
preserves effect state. Crashes and operational termination share a finite stop
budget. The global baseline allows one fault across publishing, machine stops
and projection.
***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Machines,
    Commands,
    MaxGeneration,
    MaxPublisherFailures,
    MaxMachineStops,
    MaxProjectionFailures

VARIABLES
    commandState, acceptedSeq, outboxState,
    desired, generation, commandGen, activeGen, current, cancelled,
    effectState, effectOutcome, effectGen, cancelRequested,
    eventLog, cursor, projected,
    publisherFailures, machineStops, projectionFailures

vars == <<commandState, acceptedSeq, outboxState, desired, generation,
          commandGen, activeGen, current, cancelled, effectState,
          effectOutcome, effectGen, cancelRequested, eventLog, cursor, projected,
          publisherFailures, machineStops, projectionFailures>>

NoID == 0
NoOutcome == "None"
TerminalOutcome == {"Succeeded", "Failed", "Cancelled", "Unknown"}
Range(s) == {s[i] : i \in DOMAIN s}
PendingSeq == SelectSeq(acceptedSeq, LAMBDA c : commandState[c] = "Accepted")
ActiveCurrent == {m \in Machines : activeGen[m] = generation /\ activeGen[m] # 0}
AllStopped == \A m \in Machines : activeGen[m] = 0
FailureBudget == publisherFailures + machineStops + projectionFailures <= 1

Init ==
    /\ commandState = [c \in Commands |-> "New"]
    /\ acceptedSeq = <<>>
    /\ outboxState = [c \in Commands |-> "NoRow"]
    /\ desired = "Stopped"
    /\ generation = 0
    /\ commandGen = [c \in Commands |-> 0]
    /\ activeGen = [m \in Machines |-> 0]
    /\ current = [m \in Machines |-> NoID]
    /\ cancelled = {}
    /\ effectState = [c \in Commands |-> "Missing"]
    /\ effectOutcome = [c \in Commands |-> NoOutcome]
    /\ effectGen = [c \in Commands |-> 0]
    /\ cancelRequested = [c \in Commands |-> FALSE]
    /\ eventLog = <<>>
    /\ cursor = 0
    /\ projected = <<>>
    /\ publisherFailures = 0
    /\ machineStops = 0
    /\ projectionFailures = 0

ResumeSession ==
    /\ desired = "Stopped"
    /\ generation < MaxGeneration
    /\ desired' = "Running"
    /\ generation' = generation + 1
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, commandGen, activeGen,
                   current, cancelled, effectState, effectOutcome, effectGen,
                   cancelRequested, eventLog, cursor, projected, publisherFailures,
                   machineStops, projectionFailures>>

StartSession == ResumeSession

Submit(c) ==
    /\ c \in Commands
    /\ commandState[c] = "New"
    /\ desired = "Running"
    /\ commandState' = [commandState EXCEPT ![c] = "Accepted"]
    /\ acceptedSeq' = Append(acceptedSeq, c)
    /\ outboxState' = [outboxState EXCEPT ![c] = "Unsent"]
    /\ commandGen' = [commandGen EXCEPT ![c] = generation]
    /\ UNCHANGED <<desired, generation, activeGen, current, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, machineStops, projectionFailures>>

Publish(c) ==
    /\ outboxState[c] = "Unsent"
    /\ outboxState' = [outboxState EXCEPT ![c] = "Sent"]
    /\ UNCHANGED <<commandState, acceptedSeq, desired, generation, commandGen,
                   activeGen, current, cancelled, effectState, effectOutcome,
                   effectGen, cancelRequested, eventLog, cursor, projected,
                   publisherFailures, machineStops, projectionFailures>>

MarkPublished(c) ==
    /\ outboxState[c] = "Sent"
    /\ outboxState' = [outboxState EXCEPT ![c] = "Marked"]
    /\ UNCHANGED <<commandState, acceptedSeq, desired, generation,
                   commandGen, activeGen, current, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, machineStops, projectionFailures>>

PublisherCrash(c) ==
    /\ outboxState[c] = "Sent"
    /\ publisherFailures < MaxPublisherFailures
    /\ outboxState' = [outboxState EXCEPT ![c] = "Unsent"]
    /\ publisherFailures' = publisherFailures + 1
    /\ UNCHANGED <<commandState, acceptedSeq, desired, generation,
                   commandGen, activeGen, current, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, machineStops, projectionFailures>>

Start(m) ==
    /\ m \in Machines
    /\ desired = "Running"
    /\ PendingSeq # <<>>
    /\ activeGen[m] = 0
    /\ ActiveCurrent = {}
    /\ activeGen' = [activeGen EXCEPT ![m] = generation]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, current, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, machineStops, projectionFailures>>

Begin(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ current[m] = NoID
    /\ PendingSeq # <<>>
    /\ current' = [current EXCEPT ![m] = PendingSeq[1]]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, machineStops, projectionFailures>>

Dispatch(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ current[m] # NoID
    /\ current[m] = PendingSeq[1]
    /\ commandGen[current[m]] = generation
    /\ current[m] \notin cancelled
    /\ effectState[current[m]] = "Missing"
    /\ effectState' = [effectState EXCEPT ![current[m]] = "Accepted"]
    /\ effectGen' = [effectGen EXCEPT ![current[m]] = generation]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, current, cancelled,
                   effectOutcome, cancelRequested, eventLog, cursor, projected,
                   publisherFailures, machineStops, projectionFailures>>

DuplicateDispatch(c) ==
    /\ c \in Commands
    /\ effectState[c] = "Accepted"
    /\ UNCHANGED vars

Abort(c) ==
    /\ c \in Commands
    /\ commandState[c] = "Accepted"
    /\ effectState[c] = "Missing"
    /\ effectState' = [effectState EXCEPT ![c] = "Aborted"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![c] = "Aborted"]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, current, cancelled,
                   effectGen, cancelRequested, eventLog, cursor, projected,
                   publisherFailures, machineStops, projectionFailures>>

CancelTurn(c) ==
    /\ c \in Commands
    /\ commandState[c] = "Accepted"
    /\ effectState[c] # "Aborted"
    /\ cancelled' = cancelled \cup {c}
    /\ effectState' = IF effectState[c] = "Missing"
                      THEN [effectState EXCEPT ![c] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF effectState[c] = "Missing"
                        THEN [effectOutcome EXCEPT ![c] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF effectState[c] = "Accepted"
                          THEN [cancelRequested EXCEPT ![c] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, current, effectGen,
                   eventLog, cursor, projected, publisherFailures,
                   machineStops, projectionFailures>>

StopSession ==
    /\ desired = "Running"
    /\ generation < MaxGeneration
    /\ desired' = "Stopped"
    /\ generation' = generation + 1
    /\ effectState' = [c \in Commands |->
        IF commandState[c] = "Accepted" /\ effectState[c] = "Missing"
        THEN "Aborted" ELSE effectState[c]]
    /\ effectOutcome' = [c \in Commands |->
        IF commandState[c] = "Accepted" /\ effectState[c] = "Missing"
        THEN "Aborted" ELSE effectOutcome[c]]
    /\ cancelRequested' = [c \in Commands |->
        IF effectState[c] = "Accepted" THEN TRUE ELSE cancelRequested[c]]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, commandGen,
                   activeGen, current, cancelled, effectGen, eventLog,
                   cursor, projected, publisherFailures, machineStops,
                   projectionFailures>>

SettleEffect(c, result) ==
    /\ c \in Commands
    /\ effectState[c] = "Accepted"
    /\ result \in TerminalOutcome
    /\ result # "Cancelled" \/ cancelRequested[c]
    /\ effectState' = [effectState EXCEPT ![c] = "Settled"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![c] = result]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, current, cancelled,
                   effectGen, cancelRequested, eventLog, cursor, projected,
                   publisherFailures, machineStops, projectionFailures>>

Finish(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ current[m] # NoID
    /\ current[m] = PendingSeq[1]
    /\ effectState[current[m]] \in {"Settled", "Aborted"}
    /\ commandState' = [commandState EXCEPT ![current[m]] = "Completed"]
    /\ eventLog' = Append(eventLog, current[m])
    /\ current' = [current EXCEPT ![m] = NoID]
    /\ UNCHANGED <<acceptedSeq, outboxState, desired, generation,
                   commandGen, activeGen, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, cursor, projected,
                   publisherFailures, machineStops, projectionFailures>>

MachineCrash(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ machineStops < MaxMachineStops
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ current' = [current EXCEPT ![m] = NoID]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, projectionFailures>>

TerminateMachine(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ machineStops < MaxMachineStops
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ current' = [current EXCEPT ![m] = NoID]
    /\ machineStops' = machineStops + 1
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, projectionFailures>>

StaleTerminate(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ activeGen[m] # generation
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ current' = [current EXCEPT ![m] = NoID]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, machineStops, projectionFailures>>

IdleTerminate(m) ==
    /\ m \in Machines
    /\ desired = "Running"
    /\ activeGen[m] = generation
    /\ current[m] = NoID
    /\ PendingSeq = <<>>
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, current, cancelled, effectState,
                   effectOutcome, effectGen, cancelRequested, eventLog, cursor,
                   projected, publisherFailures, machineStops, projectionFailures>>

ProjectNext ==
    /\ cursor < Len(eventLog)
    /\ projected' = Append(projected, eventLog[cursor + 1])
    /\ cursor' = cursor + 1
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, current, cancelled,
                   effectState, effectOutcome, effectGen, cancelRequested,
                   eventLog, publisherFailures, machineStops, projectionFailures>>

ProjectionCrash ==
    /\ projectionFailures < MaxProjectionFailures
    /\ projected' = <<>>
    /\ cursor' = 0
    /\ projectionFailures' = projectionFailures + 1
    /\ UNCHANGED <<commandState, acceptedSeq, outboxState, desired,
                   generation, commandGen, activeGen, current, cancelled,
                   effectState, effectOutcome, effectGen, cancelRequested,
                   eventLog, publisherFailures, machineStops>>

ClientDisconnect == UNCHANGED vars

Next ==
    \/ \E c \in Commands :
        Submit(c) \/ Publish(c) \/ MarkPublished(c) \/ PublisherCrash(c)
        \/ DuplicateDispatch(c) \/ Abort(c) \/ CancelTurn(c)
        \/ \E result \in TerminalOutcome : SettleEffect(c, result)
    \/ ResumeSession
    \/ StopSession
    \/ ClientDisconnect
    \/ \E m \in Machines :
        Start(m) \/ Begin(m) \/ Dispatch(m)
        \/ Finish(m) \/ MachineCrash(m) \/ TerminateMachine(m) \/ StaleTerminate(m) \/ IdleTerminate(m)
    \/ ProjectNext
    \/ ProjectionCrash

Fairness ==
    /\ \A c \in Commands :
        /\ WF_vars(Publish(c))
        /\ WF_vars(MarkPublished(c))
        /\ WF_vars(SettleEffect(c, "Succeeded"))
        /\ WF_vars(SettleEffect(c, "Cancelled"))
    /\ \A m \in Machines :
        /\ WF_vars(Start(m))
        /\ WF_vars(Begin(m))
        /\ WF_vars(Dispatch(m))
        /\ WF_vars(Finish(m))
        /\ WF_vars(StaleTerminate(m))
    /\ WF_vars(ProjectNext)

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ commandState \in [Commands -> {"New", "Accepted", "Completed"}]
    /\ desired \in {"Running", "Stopped"}
    /\ generation \in 0..MaxGeneration
    /\ activeGen \in [Machines -> 0..MaxGeneration]
    /\ current \in [Machines -> Commands \cup {NoID}]
    /\ effectState \in [Commands -> {"Missing", "Accepted", "Settled", "Aborted"}]
    /\ effectOutcome \in [Commands -> {NoOutcome, "Aborted"} \cup TerminalOutcome]
    /\ effectGen \in [Commands -> 0..MaxGeneration]
    /\ cancelRequested \in [Commands -> BOOLEAN]
    /\ cursor \in 0..Cardinality(Commands)

SingleCurrentMachine == desired = "Running" => Cardinality(ActiveCurrent) <= 1
StoppedHasNoCurrentMachine == desired = "Stopped" => ActiveCurrent = {}
NoNewTurnWhileStopped ==
    desired = "Stopped" => \A c \in Commands : commandGen[c] = 0 \/ commandGen[c] # generation

AcceptedSequenceInvariant ==
    \A i, j \in DOMAIN acceptedSeq : acceptedSeq[i] = acceptedSeq[j] => i = j

EffectInvariant ==
    \A c \in Commands :
        /\ effectState[c] = "Aborted" => effectOutcome[c] = "Aborted"
        /\ effectState[c] \in {"Accepted", "Settled"} => effectGen[c] = commandGen[c]
        /\ effectOutcome[c] = "Cancelled" => cancelRequested[c]

EventInvariant ==
    /\ \A i \in DOMAIN eventLog : eventLog[i] = acceptedSeq[i]
    /\ \A c \in Commands : (commandState[c] = "Completed") <=> (c \in Range(eventLog))

ProjectionInvariant ==
    /\ cursor = Len(projected)
    /\ cursor <= Len(eventLog)
    /\ \A i \in DOMAIN projected : projected[i] = eventLog[i]

CurrentReferencesPending ==
    \A m \in Machines :
        activeGen[m] = generation /\ current[m] # NoID => current[m] \in Range(PendingSeq)

RunningProgress ==
    (desired = "Running" /\ PendingSeq # <<>>) ~> (PendingSeq = <<>> \/ desired = "Stopped")

EffectSettles ==
    \A c \in Commands : effectState[c] = "Accepted" ~> effectState[c] = "Settled"

OutboxEventuallyMarked ==
    \A c \in Commands : outboxState[c] # "NoRow" ~> outboxState[c] = "Marked"

SubmittedProjectsOrStops ==
    \A c \in Commands :
        (commandState[c] = "Accepted" /\ desired = "Running")
        ~> (c \in Range(projected) \/ desired = "Stopped")

StopSettles ==
    \A g \in 1..MaxGeneration :
        (desired = "Stopped" /\ generation = g) ~> (AllStopped \/ generation > g)

TerminalStable ==
    \A c \in Commands :
        [][ /\ (effectState[c] \in {"Settled", "Aborted"}
                => /\ effectState[c]' = effectState[c]
                   /\ effectOutcome[c]' = effectOutcome[c])
            /\ (commandState[c] = "Completed" => commandState[c]' = "Completed") ]_vars

=============================================================================
