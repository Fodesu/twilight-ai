---------------------------- MODULE ApprovalControl ---------------------------
(***************************************************************************
Approval, cancellation and Turn identity for tool calls.

Each Session may have several sequential Turns, but only one active tool call.
Approval and effect records carry the Turn ID that created them. Approve and
Reject additionally name the ID being answered, so a delayed answer cannot
approve a later Turn. StopSession rejects new Turns until ResumeSession.

Pending and approved-but-undispatched calls are withdrawn on Cancel or Stop.
Already-dispatched calls follow effect cancellation. Rejected and withdrawn
calls never dispatch. Terminal results can be reset only by an explicit new
Turn with a fresh ID.
***************************************************************************)
EXTENDS Naturals, FiniteSets

CONSTANTS
    Sessions,
    MaxGeneration,
    MaxTurns

VARIABLES
    desired, generation, turnStatus, turnGen, turnID,
    approvalState, approvalTurn,
    effectState, effectOutcome, effectGen, effectTurn, cancelRequested

vars == <<desired, generation, turnStatus, turnGen, turnID, approvalState,
          approvalTurn, effectState, effectOutcome, effectGen, effectTurn,
          cancelRequested>>

NoID == 0
NoOutcome == "None"
PendingTurn == {"Active", "Cancelling"}
TerminalTurn == {"Succeeded", "Failed", "Cancelled"}
TerminalEffect == {"Settled", "Aborted"}

Init ==
    /\ desired = [s \in Sessions |-> "Stopped"]
    /\ generation = [s \in Sessions |-> 0]
    /\ turnStatus = [s \in Sessions |-> "Absent"]
    /\ turnGen = [s \in Sessions |-> 0]
    /\ turnID = [s \in Sessions |-> 0]
    /\ approvalState = [s \in Sessions |-> "None"]
    /\ approvalTurn = [s \in Sessions |-> NoID]
    /\ effectState = [s \in Sessions |-> "Missing"]
    /\ effectOutcome = [s \in Sessions |-> NoOutcome]
    /\ effectGen = [s \in Sessions |-> 0]
    /\ effectTurn = [s \in Sessions |-> NoID]
    /\ cancelRequested = [s \in Sessions |-> FALSE]

ResumeSession(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Stopped"
    /\ generation[s] < MaxGeneration
    /\ desired' = [desired EXCEPT ![s] = "Running"]
    /\ generation' = [generation EXCEPT ![s] = generation[s] + 1]
    /\ UNCHANGED <<turnStatus, turnGen, turnID, approvalState, approvalTurn,
                   effectState, effectOutcome, effectGen, effectTurn,
                   cancelRequested>>

StartSession(s) == ResumeSession(s)

StartTurn(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ turnStatus[s] \in {"Absent"} \cup TerminalTurn
    /\ turnID[s] < MaxTurns
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Active"]
    /\ turnGen' = [turnGen EXCEPT ![s] = generation[s]]
    /\ turnID' = [turnID EXCEPT ![s] = turnID[s] + 1]
    /\ approvalState' = [approvalState EXCEPT ![s] = "None"]
    /\ approvalTurn' = [approvalTurn EXCEPT ![s] = NoID]
    /\ effectState' = [effectState EXCEPT ![s] = "Missing"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = NoOutcome]
    /\ effectGen' = [effectGen EXCEPT ![s] = 0]
    /\ effectTurn' = [effectTurn EXCEPT ![s] = NoID]
    /\ cancelRequested' = [cancelRequested EXCEPT ![s] = FALSE]
    /\ UNCHANGED <<desired, generation>>

RequestApproval(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] = "Active"
    /\ approvalState[s] = "None"
    /\ effectState[s] = "Missing"
    /\ approvalState' = [approvalState EXCEPT ![s] = "Pending"]
    /\ approvalTurn' = [approvalTurn EXCEPT ![s] = turnID[s]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, effectState,
                   effectOutcome, effectGen, effectTurn, cancelRequested>>

Approve(s, id) ==
    /\ s \in Sessions
    /\ id \in 1..MaxTurns
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "Active"
    /\ approvalState[s] = "Pending"
    /\ approvalTurn[s] = id
    /\ turnID[s] = id
    /\ approvalState' = [approvalState EXCEPT ![s] = "Approved"]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, approvalTurn,
                   effectState, effectOutcome, effectGen, effectTurn, cancelRequested>>

Reject(s, id) ==
    /\ s \in Sessions
    /\ id \in 1..MaxTurns
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "Active"
    /\ approvalState[s] = "Pending"
    /\ approvalTurn[s] = id
    /\ turnID[s] = id
    /\ approvalState' = [approvalState EXCEPT ![s] = "Rejected"]
    /\ effectState' = [effectState EXCEPT ![s] = "Aborted"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = "Rejected"]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, approvalTurn,
                   effectGen, effectTurn, cancelRequested>>

CancelTurn(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] = "Active"
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Cancelling"]
    /\ approvalState' = IF effectState[s] = "Missing" /\ approvalState[s] \in {"Pending", "Approved"}
                        THEN [approvalState EXCEPT ![s] = "Withdrawn"] ELSE approvalState
    /\ effectState' = IF effectState[s] = "Missing"
                      THEN [effectState EXCEPT ![s] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF effectState[s] = "Missing"
                        THEN [effectOutcome EXCEPT ![s] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF effectState[s] = "Accepted"
                          THEN [cancelRequested EXCEPT ![s] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<desired, generation, turnGen, turnID, approvalTurn,
                   effectGen, effectTurn>>

StopSession(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ generation[s] < MaxGeneration
    /\ desired' = [desired EXCEPT ![s] = "Stopped"]
    /\ generation' = [generation EXCEPT ![s] = generation[s] + 1]
    /\ turnStatus' = [turnStatus EXCEPT ![s] =
        IF turnStatus[s] = "Active" THEN "Cancelling" ELSE turnStatus[s]]
    /\ approvalState' = IF turnStatus[s] = "Active" /\ effectState[s] = "Missing"
                            /\ approvalState[s] \in {"Pending", "Approved"}
                        THEN [approvalState EXCEPT ![s] = "Withdrawn"] ELSE approvalState
    /\ effectState' = IF turnStatus[s] = "Active" /\ effectState[s] = "Missing"
                      THEN [effectState EXCEPT ![s] = "Aborted"] ELSE effectState
    /\ effectOutcome' = IF turnStatus[s] = "Active" /\ effectState[s] = "Missing"
                        THEN [effectOutcome EXCEPT ![s] = "Aborted"] ELSE effectOutcome
    /\ cancelRequested' = IF turnStatus[s] = "Active" /\ effectState[s] = "Accepted"
                          THEN [cancelRequested EXCEPT ![s] = TRUE] ELSE cancelRequested
    /\ UNCHANGED <<turnGen, turnID, approvalTurn, effectGen, effectTurn>>

Dispatch(s) ==
    /\ s \in Sessions
    /\ desired[s] = "Running"
    /\ turnStatus[s] = "Active"
    /\ turnGen[s] = generation[s]
    /\ approvalState[s] = "Approved"
    /\ approvalTurn[s] = turnID[s]
    /\ effectState[s] = "Missing"
    /\ effectState' = [effectState EXCEPT ![s] = "Accepted"]
    /\ effectGen' = [effectGen EXCEPT ![s] = generation[s]]
    /\ effectTurn' = [effectTurn EXCEPT ![s] = turnID[s]]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, approvalState,
                   approvalTurn, effectOutcome, cancelRequested>>

SettleEffect(s, result) ==
    /\ s \in Sessions
    /\ effectState[s] = "Accepted"
    /\ result \in {"Succeeded", "Failed", "Cancelled", "Unknown"}
    /\ result # "Cancelled" \/ cancelRequested[s]
    /\ effectState' = [effectState EXCEPT ![s] = "Settled"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = result]
    /\ UNCHANGED <<desired, generation, turnStatus, turnGen, turnID, approvalState,
                   approvalTurn, effectGen, effectTurn, cancelRequested>>

FinishTurn(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] \in PendingTurn
    /\ effectState[s] \in TerminalEffect
    /\ turnStatus' = [turnStatus EXCEPT ![s] =
        IF turnStatus[s] = "Cancelling" THEN "Cancelled"
        ELSE IF effectOutcome[s] = "Succeeded" THEN "Succeeded"
        ELSE "Failed"]
    /\ UNCHANGED <<desired, generation, turnGen, turnID, approvalState, approvalTurn,
                   effectState, effectOutcome, effectGen, effectTurn, cancelRequested>>

FinishWithoutEffect(s) ==
    /\ s \in Sessions
    /\ turnStatus[s] = "Active"
    /\ approvalState[s] = "None"
    /\ effectState[s] = "Missing"
    /\ turnStatus' = [turnStatus EXCEPT ![s] = "Succeeded"]
    /\ effectState' = [effectState EXCEPT ![s] = "Settled"]
    /\ effectOutcome' = [effectOutcome EXCEPT ![s] = "Succeeded"]
    /\ UNCHANGED <<desired, generation, turnGen, turnID, approvalState, approvalTurn,
                   effectGen, effectTurn, cancelRequested>>

ClientDisconnect(s) == s \in Sessions /\ UNCHANGED vars

Next ==
    \E s \in Sessions :
        ResumeSession(s) \/ StartTurn(s) \/ RequestApproval(s) \/ CancelTurn(s)
        \/ StopSession(s) \/ Dispatch(s) \/ FinishTurn(s) \/ FinishWithoutEffect(s) \/ ClientDisconnect(s)
        \/ \E id \in 1..MaxTurns : Approve(s, id) \/ Reject(s, id)
        \/ \E result \in {"Succeeded", "Failed", "Cancelled", "Unknown"} : SettleEffect(s, result)

Fairness ==
    \A s \in Sessions :
        /\ WF_vars(Dispatch(s))
        /\ WF_vars(FinishTurn(s))
        /\ WF_vars(FinishWithoutEffect(s))
        /\ WF_vars(SettleEffect(s, "Succeeded"))
        /\ WF_vars(SettleEffect(s, "Cancelled"))
        /\ \A id \in 1..MaxTurns : WF_vars(Approve(s, id)) /\ WF_vars(Reject(s, id))

Spec == Init /\ [][Next]_vars /\ Fairness

TypeInvariant ==
    /\ desired \in [Sessions -> {"Running", "Stopped"}]
    /\ generation \in [Sessions -> 0..MaxGeneration]
    /\ turnStatus \in [Sessions -> {"Absent", "Active", "Cancelling"} \cup TerminalTurn]
    /\ turnGen \in [Sessions -> 0..MaxGeneration]
    /\ turnID \in [Sessions -> 0..MaxTurns]
    /\ approvalState \in [Sessions -> {"None", "Pending", "Approved", "Rejected", "Withdrawn"}]
    /\ approvalTurn \in [Sessions -> 0..MaxTurns]
    /\ effectState \in [Sessions -> {"Missing", "Accepted"} \cup TerminalEffect]
    /\ effectOutcome \in [Sessions -> {NoOutcome, "Aborted", "Rejected", "Succeeded", "Failed", "Cancelled", "Unknown"}]
    /\ effectGen \in [Sessions -> 0..MaxGeneration]
    /\ effectTurn \in [Sessions -> 0..MaxTurns]
    /\ cancelRequested \in [Sessions -> BOOLEAN]

ApprovalInvariant ==
    \A s \in Sessions :
        /\ approvalState[s] = "Pending" =>
            /\ turnStatus[s] = "Active"
            /\ approvalTurn[s] = turnID[s]
        /\ approvalState[s] = "Approved" /\ effectState[s] = "Missing" =>
            /\ turnStatus[s] = "Active"
            /\ approvalTurn[s] = turnID[s]
            /\ turnGen[s] = generation[s]
        /\ approvalState[s] = "Withdrawn" => effectState[s] = "Aborted"
        /\ approvalState[s] = "Rejected" => effectOutcome[s] = "Rejected"
        /\ turnStatus[s] = "Cancelling" => approvalState[s] # "Pending"

EffectInvariant ==
    \A s \in Sessions :
        /\ (effectState[s] = "Accepted" \/ (effectState[s] = "Settled" /\ effectTurn[s] # NoID)) =>
            /\ approvalState[s] = "Approved"
            /\ approvalTurn[s] = turnID[s]
            /\ effectTurn[s] = turnID[s]
            /\ effectGen[s] = turnGen[s]
        /\ effectState[s] = "Aborted" => effectOutcome[s] \in {"Aborted", "Rejected"}
        /\ effectOutcome[s] = "Cancelled" => cancelRequested[s]
        /\ cancelRequested[s] => turnStatus[s] \in {"Cancelling", "Cancelled"}
        /\ turnStatus[s] \in {"Cancelling", "Cancelled"} => effectState[s] # "Missing"

TurnInvariant ==
    \A s \in Sessions :
        /\ turnStatus[s] = "Succeeded" => effectOutcome[s] = "Succeeded"
        /\ turnStatus[s] = "Failed" => effectOutcome[s] \in {"Failed", "Unknown", "Aborted", "Rejected"}

NoNewTurnWhileStopped ==
    \A s \in Sessions :
        desired[s] = "Stopped" => turnGen[s] = 0 \/ turnGen[s] # generation[s]

AcceptedEffectSettles ==
    \A s \in Sessions : effectState[s] = "Accepted" ~> effectState[s] = "Settled"

ApprovedDispatchesOrStops ==
    \A s \in Sessions :
        (approvalState[s] = "Approved" /\ turnStatus[s] = "Active" /\ desired[s] = "Running")
        ~> (effectState[s] \in {"Accepted", "Settled"} \/ desired[s] = "Stopped" \/ turnStatus[s] = "Cancelling")

PendingApprovalResolvesOrStops ==
    \A s \in Sessions :
        (approvalState[s] = "Pending" /\ desired[s] = "Running")
        ~> (approvalState[s] \in {"Approved", "Rejected", "Withdrawn"} \/ desired[s] = "Stopped")

RunningTurnsFinishOrStop ==
    \A s \in Sessions :
        (turnStatus[s] \in PendingTurn /\ desired[s] = "Running")
        ~> (turnStatus[s] \in TerminalTurn \/ desired[s] = "Stopped")

TerminalStable ==
    \A s \in Sessions :
        [][ /\ (effectState[s] \in TerminalEffect
                => /\ effectState[s]' = effectState[s]
                   /\ effectOutcome[s]' = effectOutcome[s]
                   \/ turnID[s]' # turnID[s])
            /\ (turnStatus[s] \in TerminalTurn
                => turnStatus[s]' = turnStatus[s] \/ turnID[s]' # turnID[s]) ]_vars

=============================================================================
