---------------------------- MODULE AgentMachine ----------------------------
(***************************************************************************
A client-independent CQRS lifecycle model for one logical Session.

A normal command is durably submitted before a machine is started. Submitting
while stopped requests a new generation. Starting, executing and terminating
processes are separate actions, so delayed starts and stale processes can
interleave freely. Cancel uses a separate control action. Stop advances the
Session generation; stale processes may still exist but cannot finish work.

The model deliberately abstracts away a broker, transport, read projections
and effect payloads. It checks the lifecycle and ordering rules on which those
implementations will rely.
***************************************************************************)
EXTENDS Naturals, Sequences, FiniteSets

CONSTANTS
    Machines,
    Commands,
    MaxGeneration,
    MaxFailures

VARIABLES
    desired,        \* "Running" or "Stopped"
    generation,     \* current Session generation
    activeGen,      \* machine -> generation, zero means no running process
    current,        \* machine -> command being finished, zero means none
    queue,          \* durable per-Session FIFO of normal command IDs
    commandGen,     \* command -> generation assigned at submission
    submitted,
    completed,
    cancelled,
    effects,        \* unique effect IDs accepted by an executor
    effectGen,      \* command -> generation in which its effect completed
    failures

vars == <<desired, generation, activeGen, current, queue, commandGen,
          submitted, completed, cancelled, effects, effectGen, failures>>

NoCommand == 0
CommandIDs == Commands \cup {NoCommand}
ActiveCurrent == {m \in Machines : activeGen[m] = generation /\ activeGen[m] # 0}
QueueIDs == {queue[i] : i \in DOMAIN queue}
AllStopped == \A m \in Machines : activeGen[m] = NoCommand

Init ==
    /\ desired = "Stopped"
    /\ generation = 0
    /\ activeGen = [m \in Machines |-> 0]
    /\ current = [m \in Machines |-> NoCommand]
    /\ queue = <<>>
    /\ commandGen = [c \in Commands |-> 0]
    /\ submitted = {}
    /\ completed = {}
    /\ cancelled = {}
    /\ effects = {}
    /\ effectGen = [c \in Commands |-> 0]
    /\ failures = 0

Submit(c) ==
    /\ c \in Commands \ submitted
    /\ desired = "Running" \/ generation < MaxGeneration
    /\ LET newGeneration == IF desired = "Stopped" THEN generation + 1 ELSE generation IN
        /\ desired' = "Running"
        /\ generation' = newGeneration
        /\ commandGen' = [commandGen EXCEPT ![c] = newGeneration]
        /\ submitted' = submitted \cup {c}
        /\ queue' = Append(queue, c)
    /\ UNCHANGED <<activeGen, current, completed, cancelled, effects, effectGen, failures>>

Cancel(c) ==
    /\ c \in submitted \ completed
    /\ c \notin effects
    /\ cancelled' = cancelled \cup {c}
    /\ UNCHANGED <<desired, generation, activeGen, current, queue, commandGen,
                   submitted, completed, effects, effectGen, failures>>

Stop ==
    /\ desired = "Running"
    /\ generation < MaxGeneration
    /\ desired' = "Stopped"
    /\ generation' = generation + 1
    /\ UNCHANGED <<activeGen, current, queue, commandGen, submitted, completed,
                   cancelled, effects, effectGen, failures>>

Start(m) ==
    /\ m \in Machines
    /\ desired = "Running"
    /\ queue # <<>>
    /\ activeGen[m] = 0
    /\ ActiveCurrent = {}
    /\ activeGen' = [activeGen EXCEPT ![m] = generation]
    /\ UNCHANGED <<desired, generation, current, queue, commandGen, submitted,
                   completed, cancelled, effects, effectGen, failures>>

Begin(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ current[m] = NoCommand
    /\ queue # <<>>
    /\ current' = [current EXCEPT ![m] = queue[1]]
    /\ UNCHANGED <<desired, generation, activeGen, queue, commandGen, submitted,
                   completed, cancelled, effects, effectGen, failures>>

Complete(m) ==
    /\ m \in Machines
    /\ activeGen[m] = generation
    /\ current[m] # NoCommand
    /\ queue # <<>>
    /\ current[m] = queue[1]
    /\ LET c == current[m]
           valid == commandGen[c] = generation /\ c \notin cancelled IN
        /\ queue' = Tail(queue)
        /\ current' = [current EXCEPT ![m] = NoCommand]
        /\ completed' = completed \cup {c}
        /\ effects' = IF valid THEN effects \cup {c} ELSE effects
        /\ effectGen' = IF valid THEN [effectGen EXCEPT ![c] = generation] ELSE effectGen
    /\ UNCHANGED <<desired, generation, activeGen, commandGen, submitted, cancelled, failures>>

Crash(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ failures < MaxFailures
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ current' = [current EXCEPT ![m] = NoCommand]
    /\ failures' = failures + 1
    /\ UNCHANGED <<desired, generation, queue, commandGen, submitted, completed,
                   cancelled, effects, effectGen>>

StaleTerminate(m) ==
    /\ m \in Machines
    /\ activeGen[m] # 0
    /\ activeGen[m] # generation
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ current' = [current EXCEPT ![m] = NoCommand]
    /\ UNCHANGED <<desired, generation, queue, commandGen, submitted, completed,
                   cancelled, effects, effectGen, failures>>

IdleTerminate(m) ==
    /\ m \in Machines
    /\ desired = "Running"
    /\ activeGen[m] = generation
    /\ current[m] = NoCommand
    /\ queue = <<>>
    /\ activeGen' = [activeGen EXCEPT ![m] = 0]
    /\ UNCHANGED <<desired, generation, current, queue, commandGen, submitted,
                   completed, cancelled, effects, effectGen, failures>>

Next ==
    \/ \E c \in Commands : Submit(c) \/ Cancel(c)
    \/ Stop
    \/ \E m \in Machines : Start(m) \/ Begin(m) \/ Complete(m) \/ Crash(m)
                           \/ StaleTerminate(m) \/ IdleTerminate(m)

Fairness ==
    \A m \in Machines :
        /\ WF_vars(Start(m))
        /\ WF_vars(Begin(m))
        /\ WF_vars(Complete(m))
        /\ WF_vars(StaleTerminate(m))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ desired \in {"Running", "Stopped"}
    /\ generation \in 0..MaxGeneration
    /\ activeGen \in [Machines -> 0..MaxGeneration]
    /\ current \in [Machines -> CommandIDs]
    /\ commandGen \in [Commands -> 0..MaxGeneration]
    /\ effectGen \in [Commands -> 0..MaxGeneration]
    /\ submitted \subseteq Commands
    /\ completed \subseteq submitted
    /\ cancelled \subseteq submitted
    /\ effects \subseteq completed
    /\ failures \in 0..MaxFailures

SingleCurrentMachine ==
    desired = "Running" => Cardinality(ActiveCurrent) <= 1

StoppedHasNoCurrentMachine ==
    desired = "Stopped" => ActiveCurrent = {}

EffectGenerationMatches ==
    \A c \in effects : effectGen[c] = commandGen[c]

CancelEffectExclusion ==
    effects \cap cancelled = {}

QueueUnique ==
    \A i, j \in DOMAIN queue : queue[i] = queue[j] => i = j

CurrentReferencesQueue ==
    \A m \in Machines :
        activeGen[m] = generation /\ current[m] # NoCommand => current[m] \in QueueIDs

StopSettles ==
    \A g \in 1..MaxGeneration :
        (desired = "Stopped" /\ generation = g) ~> (AllStopped \/ generation > g)

WorkProgress ==
    (desired = "Running" /\ queue # <<>>) ~> (queue = <<>> \/ desired = "Stopped")

=============================================================================
