---------------------------- MODULE CommandOutbox ----------------------------
(***************************************************************************
A CQRS command, outbox and query-projection model.

Submit atomically creates the command record, its total-order position and an
outbox row. Publishing and MarkPublished are separate, so a crash after Send
can publish a duplicate. Handlers use at-least-once delivery and idempotently
complete commands while appending their domain event in the same atomic step.
Handlers may receive later commands first; completion still follows the
command's assigned position.

The query projection reads the domain-event prefix at its cursor. Projection
updates and cursor advances are atomic. A projection crash discards the local
read model and rebuilds it from the log. Query results may lag behind command
completion; linearizable read-your-writes is intentionally not asserted.
***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Commands,
    Handlers,
    MaxPublisherFailures,
    MaxHandlerFailures,
    MaxProjectionFailures

VARIABLES
    commandState,   \* command -> New, Accepted or Completed
    position,       \* command -> position assigned at submission
    acceptedSeq,    \* durable submission order
    outboxState,    \* command -> NoRow, Unsent, Sending, Sent or Marked
    broker,         \* at-least-once command messages, including duplicates
    handling,       \* handler -> command being processed, zero means none
    eventLog,       \* domain events in command-completion order
    effects,        \* unique command effects produced by handlers
    cursor,         \* number of domain events in the read model
    projected,      \* local query read model
    publisherFailures,
    handlerFailures,
    projectionFailures

vars == <<commandState, position, acceptedSeq, outboxState, broker, handling,
          eventLog, effects, cursor, projected, publisherFailures,
          handlerFailures, projectionFailures>>

NoCommand == 0
Range(s) == {s[i] : i \in DOMAIN s}
Preceded(c) ==
    IF position[c] = 1
    THEN TRUE
    ELSE commandState[acceptedSeq[position[c] - 1]] = "Completed"

Init ==
    /\ commandState = [c \in Commands |-> "New"]
    /\ position = [c \in Commands |-> 0]
    /\ acceptedSeq = <<>>
    /\ outboxState = [c \in Commands |-> "NoRow"]
    /\ broker = <<>>
    /\ handling = [h \in Handlers |-> NoCommand]
    /\ eventLog = <<>>
    /\ effects = {}
    /\ cursor = 0
    /\ projected = <<>>
    /\ publisherFailures = 0
    /\ handlerFailures = 0
    /\ projectionFailures = 0

Submit(c) ==
    /\ c \in Commands
    /\ commandState[c] = "New"
    /\ commandState' = [commandState EXCEPT ![c] = "Accepted"]
    /\ position' = [position EXCEPT ![c] = Len(acceptedSeq) + 1]
    /\ acceptedSeq' = Append(acceptedSeq, c)
    /\ outboxState' = [outboxState EXCEPT ![c] = "Unsent"]
    /\ UNCHANGED <<broker, handling, eventLog, effects, cursor, projected,
                   publisherFailures, handlerFailures, projectionFailures>>

SubmitRetry(c) ==
    /\ c \in Commands
    /\ commandState[c] # "New"
    /\ UNCHANGED vars

StartPublish(c) ==
    /\ c \in Commands
    /\ outboxState[c] = "Unsent"
    /\ outboxState' = [outboxState EXCEPT ![c] = "Sending"]
    /\ UNCHANGED <<commandState, position, acceptedSeq, broker, handling,
                   eventLog, effects, cursor, projected, publisherFailures,
                   handlerFailures, projectionFailures>>

PublishSend(c) ==
    /\ c \in Commands
    /\ outboxState[c] = "Sending"
    /\ broker' = Append(broker, c)
    /\ outboxState' = [outboxState EXCEPT ![c] = "Sent"]
    /\ UNCHANGED <<commandState, position, acceptedSeq, handling, eventLog,
                   effects, cursor, projected, publisherFailures,
                   handlerFailures, projectionFailures>>

MarkPublished(c) ==
    /\ c \in Commands
    /\ outboxState[c] = "Sent"
    /\ outboxState' = [outboxState EXCEPT ![c] = "Marked"]
    /\ UNCHANGED <<commandState, position, acceptedSeq, broker, handling,
                   eventLog, effects, cursor, projected, publisherFailures,
                   handlerFailures, projectionFailures>>

PublisherCrash(c) ==
    /\ c \in Commands
    /\ outboxState[c] \in {"Sending", "Sent"}
    /\ publisherFailures < MaxPublisherFailures
    /\ outboxState' = [outboxState EXCEPT ![c] = "Unsent"]
    /\ publisherFailures' = publisherFailures + 1
    /\ UNCHANGED <<commandState, position, acceptedSeq, broker, handling,
                   eventLog, effects, cursor, projected, handlerFailures,
                   projectionFailures>>

Receive(h) ==
    /\ h \in Handlers
    /\ handling[h] = NoCommand
    /\ broker # <<>>
    /\ handling' = [handling EXCEPT ![h] = broker[1]]
    /\ broker' = Tail(broker)
    /\ UNCHANGED <<commandState, position, acceptedSeq, outboxState, eventLog,
                   effects, cursor, projected, publisherFailures,
                   handlerFailures, projectionFailures>>

Apply(h) ==
    /\ h \in Handlers
    /\ handling[h] # NoCommand
    /\ LET c == handling[h] IN
        /\ Preceded(c)
        /\ IF commandState[c] = "Accepted"
           THEN /\ commandState' = [commandState EXCEPT ![c] = "Completed"]
                /\ eventLog' = Append(eventLog, c)
                /\ effects' = effects \cup {c}
           ELSE UNCHANGED <<commandState, eventLog, effects>>
        /\ handling' = [handling EXCEPT ![h] = NoCommand]
    /\ UNCHANGED <<position, acceptedSeq, outboxState, broker, cursor, projected,
                   publisherFailures, handlerFailures, projectionFailures>>

RetryLater(h) ==
    /\ h \in Handlers
    /\ handling[h] # NoCommand
    /\ ~Preceded(handling[h])
    /\ broker' = Append(broker, handling[h])
    /\ handling' = [handling EXCEPT ![h] = NoCommand]
    /\ UNCHANGED <<commandState, position, acceptedSeq, outboxState, eventLog,
                   effects, cursor, projected, publisherFailures,
                   handlerFailures, projectionFailures>>

HandlerCrash(h) ==
    /\ h \in Handlers
    /\ handlerFailures < MaxHandlerFailures
    /\ broker' = IF handling[h] = NoCommand
                 THEN broker
                 ELSE Append(broker, handling[h])
    /\ handling' = [handling EXCEPT ![h] = NoCommand]
    /\ handlerFailures' = handlerFailures + 1
    /\ UNCHANGED <<commandState, position, acceptedSeq, outboxState, eventLog,
                   effects, cursor, projected, publisherFailures,
                   projectionFailures>>

ProjectNext ==
    /\ cursor < Len(eventLog)
    /\ projected' = Append(projected, eventLog[cursor + 1])
    /\ cursor' = cursor + 1
    /\ UNCHANGED <<commandState, position, acceptedSeq, outboxState, broker,
                   handling, eventLog, effects, publisherFailures,
                   handlerFailures, projectionFailures>>

ProjectionCrash ==
    /\ projectionFailures < MaxProjectionFailures
    /\ projected' = <<>>
    /\ cursor' = 0
    /\ projectionFailures' = projectionFailures + 1
    /\ UNCHANGED <<commandState, position, acceptedSeq, outboxState, broker,
                   handling, eventLog, effects, publisherFailures,
                   handlerFailures>>

Next ==
    \/ \E c \in Commands :
        Submit(c) \/ SubmitRetry(c) \/ StartPublish(c) \/ PublishSend(c) \/ MarkPublished(c)
        \/ PublisherCrash(c)
    \/ \E h \in Handlers : Receive(h) \/ Apply(h) \/ RetryLater(h) \/ HandlerCrash(h)
    \/ ProjectNext
    \/ ProjectionCrash

Fairness ==
    /\ \A c \in Commands :
        /\ WF_vars(StartPublish(c))
        /\ WF_vars(PublishSend(c))
        /\ WF_vars(MarkPublished(c))
    /\ \A h \in Handlers :
        /\ WF_vars(Receive(h))
        /\ WF_vars(Apply(h))
        /\ WF_vars(RetryLater(h))
    /\ WF_vars(ProjectNext)

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ commandState \in [Commands -> {"New", "Accepted", "Completed"}]
    /\ position \in [Commands -> 0..Cardinality(Commands)]
    /\ outboxState \in [Commands -> {"NoRow", "Unsent", "Sending", "Sent", "Marked"}]
    /\ handling \in [Handlers -> Commands \cup {NoCommand}]
    /\ effects \subseteq Commands
    /\ cursor \in 0..Cardinality(Commands)
    /\ publisherFailures \in 0..MaxPublisherFailures
    /\ handlerFailures \in 0..MaxHandlerFailures
    /\ projectionFailures \in 0..MaxProjectionFailures

OutboxInvariant ==
    \A c \in Commands :
        (outboxState[c] = "NoRow") <=> (commandState[c] = "New")

AcceptedSequenceInvariant ==
    /\ \A i, j \in DOMAIN acceptedSeq : acceptedSeq[i] = acceptedSeq[j] => i = j
    /\ \A i \in DOMAIN acceptedSeq : position[acceptedSeq[i]] = i

BrokerInvariant ==
    /\ Range(broker) \subseteq Range(acceptedSeq)
    /\ Range(handling) \ {NoCommand} \subseteq Range(acceptedSeq)

EventOrderInvariant ==
    \A i \in DOMAIN eventLog : eventLog[i] = acceptedSeq[i]

EffectInvariant ==
    /\ effects = Range(eventLog)
    /\ \A c \in Commands : (commandState[c] = "Completed") <=> (c \in effects)

ProjectionInvariant ==
    /\ cursor = Len(projected)
    /\ cursor <= Len(eventLog)
    /\ \A i \in DOMAIN projected : projected[i] = eventLog[i]
    /\ Range(projected) \subseteq effects

CommandCompletes ==
    \A c \in Commands :
        commandState[c] \in {"Accepted", "Completed"} ~> commandState[c] = "Completed"

OutboxEventuallyMarked ==
    \A c \in Commands : outboxState[c] # "NoRow" ~> outboxState[c] = "Marked"

SubmittedEventuallyProjected ==
    \A c \in Commands : commandState[c] # "New" ~> c \in Range(projected)

ProjectionCatchesUp ==
    Len(eventLog) > 0 ~> cursor = Len(eventLog)

TerminalStable ==
    \A c \in Commands :
        [][ commandState[c] = "Completed" => commandState[c]' = "Completed" ]_vars

=============================================================================
