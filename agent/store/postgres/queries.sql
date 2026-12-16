-- name: NextEventSequence :one
UPDATE sessions SET next_event_sequence=next_event_sequence+1, updated_at=now()
WHERE session_id=$1 RETURNING next_event_sequence-1;

-- name: InsertDomainEvent :exec
INSERT INTO domain_events(
  event_id, session_id, sequence, generation, command_id, turn_id, effect_id,
  type, effect_outcome, approval_id, approval_status, payload, occurred_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,COALESCE($13,now()));

-- name: GetSessionReceipt :one
SELECT generation,status,kind FROM session_receipts WHERE session_id=$1 AND request_id=$2;

-- name: InsertSession :exec
INSERT INTO sessions(session_id, generation, status) VALUES ($1,1,'running');

-- name: InsertProjectionCursor :exec
INSERT INTO projection_cursors(session_id) VALUES ($1);

-- name: InsertSessionReceipt :exec
INSERT INTO session_receipts(session_id,request_id,kind,generation,status)
VALUES ($1,$2,$3,$4,$5);

-- name: GetSessionForUpdate :one
SELECT generation,status FROM sessions WHERE session_id=$1 FOR UPDATE;

-- name: GetSession :one
SELECT generation,status FROM sessions WHERE session_id=$1;

-- name: UpdateSessionStatus :exec
UPDATE sessions SET generation=$2,status=$3,updated_at=now() WHERE session_id=$1;

-- name: UpdateCommandsCancelling :exec
UPDATE commands SET status='cancelling',updated_at=now()
WHERE session_id=$1 AND status IN ('accepted','active');

-- name: AbortUnstartedSessionEffects :exec
UPDATE effects SET state='aborted',outcome='aborted',updated_at=now()
WHERE session_id=$1 AND state='accepted' AND attempts=0;

-- name: CancelAcceptedSessionEffects :exec
UPDATE effects SET cancel_requested=true,cancel_attempt=attempts,updated_at=now()
WHERE session_id=$1 AND state='accepted';

-- name: WithdrawSessionApprovals :many
UPDATE approvals SET status='withdrawn',resolved_at=now()
WHERE approvals.session_id=$1 AND approvals.status IN ('pending','approved')
  AND approvals.turn_id NOT IN (SELECT turn_id FROM effects WHERE effects.session_id=$1 AND state='accepted')
RETURNING approval_id,turn_id;

-- name: InsertCommand :execrows
INSERT INTO commands(session_id,command_id,turn_id,generation,status,body)
VALUES ($1,$2,$3,$4,'accepted',$5) ON CONFLICT (session_id,command_id) DO NOTHING;

-- name: ListUnfinishedCommands :many
SELECT command_id,turn_id,generation,status FROM commands
WHERE session_id=$1 AND status IN ('accepted','active','cancelling') ORDER BY created_at,command_id LIMIT $2;

-- name: ListAllUnfinishedCommands :many
SELECT session_id,command_id,turn_id,generation,status FROM commands
WHERE status IN ('accepted','active','cancelling') ORDER BY created_at,session_id,command_id LIMIT $1;

-- name: ListAdvanceableWaits :many
SELECT w.session_id,w.wait_id,w.turn_id,w.generation,w.kind,w.status,w.request_payload,w.response_payload,w.expires_at,w.resolved_at
FROM waits w JOIN commands c ON c.session_id=w.session_id AND c.turn_id=w.turn_id
WHERE w.status IN ('answered','rejected','withdrawn','expired')
  AND c.status IN ('accepted','active','cancelling')
ORDER BY w.resolved_at,w.session_id,w.wait_id LIMIT $1;

-- name: AcquireMachine :one
INSERT INTO agent_machines(session_id,machine_id,generation,lease_token,lease_until)
VALUES ($1,$2,$3,1,now()+make_interval(secs=>$4::int))
ON CONFLICT (session_id) DO UPDATE SET
  machine_id=$2,generation=$3,lease_token=agent_machines.lease_token+1,lease_until=now()+make_interval(secs=>$4::int)
WHERE agent_machines.lease_until<now() OR agent_machines.machine_id=$2
RETURNING machine_id,generation,lease_token,lease_until;

-- name: RenewMachineLease :execrows
UPDATE agent_machines SET lease_until=now()+make_interval(secs=>$4::int)
WHERE session_id=$1 AND machine_id=$2 AND lease_token=$3 AND lease_until>now();

-- name: ReleaseMachine :exec
DELETE FROM agent_machines WHERE session_id=$1 AND machine_id=$2 AND lease_token=$3;

-- name: GetMachineLease :one
SELECT machine_id,generation,lease_token,lease_until FROM agent_machines WHERE session_id=$1;

-- name: ListExpiredMachineLeases :many
SELECT session_id,machine_id,generation,lease_token,lease_until FROM agent_machines
WHERE lease_until<now() ORDER BY lease_until,session_id LIMIT $1;

-- name: ListActiveTurnIDs :many
SELECT turn_id FROM commands WHERE session_id=$1 AND status IN ('accepted','active','cancelling') ORDER BY created_at,turn_id;

-- name: GetCommandIdentity :one
SELECT turn_id,body FROM commands WHERE session_id=$1 AND command_id=$2;

-- name: GetCommand :one
SELECT turn_id,generation,status,body,effect_id,effect_outcome,approval_id,approval_status
FROM commands WHERE session_id=$1 AND command_id=$2;

-- name: GetCommandForUpdate :one
SELECT turn_id,generation,status,body,effect_id,effect_outcome,approval_id,approval_status
FROM commands WHERE session_id=$1 AND command_id=$2 FOR UPDATE;

-- name: GetProjectedCommand :one
SELECT turn_id,generation,status,body,effect_id,effect_outcome,approval_id,approval_status
FROM command_projection WHERE session_id=$1 AND command_id=$2;

-- name: GetCommandByTurnForUpdate :one
SELECT command_id,generation,status FROM commands WHERE session_id=$1 AND turn_id=$2 FOR UPDATE;

-- name: GetCommandIDByTurn :one
SELECT command_id FROM commands WHERE session_id=$1 AND turn_id=$2;

-- name: InsertOutbox :exec
INSERT INTO outbox(session_id,command_id,state,payload) VALUES ($1,$2,'unsent',$3);

-- name: PendingOutbox :many
SELECT session_id,command_id,state,payload FROM outbox
WHERE state='unsent' ORDER BY created_at, session_id, command_id LIMIT $1;

-- name: MarkOutboxSent :exec
UPDATE outbox SET state='sent' WHERE session_id=$1 AND command_id=$2 AND state='unsent';

-- name: MarkOutboxPublished :execrows
UPDATE outbox SET state='marked',published_at=now()
WHERE session_id=$1 AND command_id=$2 AND state='sent';

-- name: GetOutboxState :one
SELECT state FROM outbox WHERE session_id=$1 AND command_id=$2;

-- name: CancelCommand :exec
UPDATE commands SET status='cancelling',updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: CancelAcceptedEffect :execrows
UPDATE effects SET cancel_requested=true,cancel_attempt=attempts,updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND state='accepted';

-- name: CompleteCommand :exec
UPDATE commands SET status=$3,effect_outcome=$4,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: GetEventsAfter :many
SELECT event_id,session_id,sequence,generation,command_id,turn_id,effect_id,
  type,effect_outcome,approval_id,approval_status,payload,occurred_at FROM domain_events
WHERE session_id=$1 AND sequence>$2 ORDER BY sequence LIMIT $3;

-- name: GetNextEventSequence :one
SELECT sequence FROM domain_events WHERE session_id=$1 AND sequence>$2 ORDER BY sequence LIMIT 1;

-- name: GetProjectionCursorForUpdate :one
SELECT cursor FROM projection_cursors WHERE session_id=$1 FOR UPDATE;

-- name: GetNextProjectionEvent :one
SELECT sequence,generation,command_id,turn_id,effect_id,type,effect_outcome,approval_id,approval_status,payload
FROM domain_events WHERE session_id=$1 AND sequence>$2 ORDER BY sequence LIMIT 1;

-- name: InsertCommandProjection :exec
INSERT INTO command_projection(session_id,command_id,turn_id,generation,status,body)
VALUES ($1,$2,$3,$4,'accepted',$5) ON CONFLICT (session_id,command_id) DO NOTHING;

-- name: UpdateProjectionEffectAccepted :exec
UPDATE command_projection SET status='active',effect_id=$3,effect_outcome=NULL,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: UpdateProjectionApproval :exec
UPDATE command_projection SET approval_id=$3,approval_status=$4,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: UpdateProjectionEffectOutcome :exec
UPDATE command_projection SET effect_outcome=$3,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: UpdateProjectionTurnCompleted :exec
UPDATE command_projection SET status=$3,effect_outcome=$4,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: AdvanceProjectionCursor :exec
UPDATE projection_cursors SET cursor=$2 WHERE session_id=$1;

-- name: DeleteCommandProjection :exec
DELETE FROM command_projection WHERE session_id=$1;

-- name: ResetProjectionCursor :exec
UPDATE projection_cursors SET cursor=0 WHERE session_id=$1;

-- name: InsertWait :execrows
INSERT INTO waits(session_id,wait_id,turn_id,generation,kind,status,request_payload,expires_at)
VALUES ($1,$2,$3,$4,$5,'pending',$6,$7) ON CONFLICT (session_id,wait_id) DO NOTHING;

-- name: GetWaitForUpdate :one
SELECT session_id,wait_id,turn_id,generation,kind,status,request_payload,response_payload,expires_at,resolved_at FROM waits
WHERE session_id=$1 AND wait_id=$2 FOR UPDATE;

-- name: GetWait :one
SELECT session_id,wait_id,turn_id,generation,kind,status,request_payload,response_payload,expires_at,resolved_at FROM waits
WHERE session_id=$1 AND wait_id=$2;

-- name: UpdateWaitStatus :exec
UPDATE waits SET status=$3,response_payload=$4,resolved_at=now()
WHERE session_id=$1 AND wait_id=$2;

-- name: WithdrawSessionWaits :many
UPDATE waits SET status='withdrawn',resolved_at=now()
WHERE session_id=$1 AND status='pending'
RETURNING wait_id,turn_id,kind;

-- name: WithdrawTurnWaits :many
UPDATE waits SET status='withdrawn',resolved_at=now()
WHERE session_id=$1 AND turn_id=$2 AND status='pending'
RETURNING wait_id,turn_id,kind;

-- name: PendingWaits :many
SELECT session_id,wait_id,turn_id,generation,kind,status,request_payload,response_payload,expires_at,resolved_at
FROM waits WHERE status='pending' ORDER BY created_at, session_id, wait_id LIMIT $1;

-- name: ExpiredWaits :many
SELECT session_id,wait_id,turn_id,generation,kind,status,request_payload,response_payload,expires_at,resolved_at
FROM waits WHERE status='pending' AND expires_at IS NOT NULL AND expires_at<=now()
ORDER BY expires_at, session_id, wait_id LIMIT $1;

-- name: InsertApproval :execrows
INSERT INTO approvals(session_id,approval_id,turn_id,generation,status)
VALUES ($1,$2,$3,$4,'pending') ON CONFLICT (session_id,approval_id) DO NOTHING;

-- name: GetApprovalForUpdate :one
SELECT turn_id,generation,status FROM approvals WHERE session_id=$1 AND approval_id=$2 FOR UPDATE;

-- name: GetApproval :one
SELECT turn_id,generation,status FROM approvals WHERE session_id=$1 AND approval_id=$2;

-- name: UpdateApprovalStatus :exec
UPDATE approvals SET status=$3,resolved_at=now() WHERE session_id=$1 AND approval_id=$2;

-- name: UpdateCommandApproval :exec
UPDATE commands SET approval_id=$3,approval_status=$4,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: RejectEffect :exec
UPDATE effects SET state='aborted',outcome='rejected',updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND state='accepted';

-- name: WithdrawTurnApprovals :many
UPDATE approvals SET status='withdrawn',resolved_at=now()
WHERE approvals.session_id=$1 AND approvals.turn_id=$2 AND approvals.status IN ('pending','approved')
  AND approvals.turn_id NOT IN (SELECT turn_id FROM effects WHERE effects.session_id=$1 AND state='accepted')
RETURNING approval_id,turn_id;

-- name: InsertEffect :execrows
INSERT INTO effects(
  session_id,effect_id,turn_id,generation,state,kind,model_ref,tool_ref,
  canonical_payload,payload_digest,replay_policy,response_policy,placement)
VALUES ($1,$2,$3,$4,'accepted',$5,$6,$7,$8,$9,$10,$11,$12) ON CONFLICT (session_id,effect_id) DO NOTHING;

-- name: GetEffectDigest :one
SELECT payload_digest FROM effects WHERE session_id=$1 AND effect_id=$2;

-- name: UpdateCommandEffectAccepted :exec
UPDATE commands SET status='active',effect_id=$3,updated_at=now()
WHERE session_id=$1 AND command_id=$2;

-- name: InsertAbortedEffect :exec
INSERT INTO effects(
  session_id,effect_id,turn_id,generation,state,kind,canonical_payload,payload_digest,replay_policy,outcome)
VALUES ($1,$2,$3,$4,'aborted','model','{}','aborted','unknown','aborted') ON CONFLICT (session_id,effect_id) DO NOTHING;

-- name: ClaimEffect :execrows
UPDATE effects SET owner=$3,lease_token=lease_token+1,lease_until=now()+make_interval(secs=>$4::int),updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND state='accepted' AND (owner='' OR lease_until<now());

-- name: RenewEffectLease :execrows
UPDATE effects SET lease_until=now()+make_interval(secs=>$4::int),updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND owner=$3 AND lease_token=$5 AND lease_until>now();

-- name: ReleaseEffectOwner :exec
UPDATE effects SET owner='',lease_until=NULL,updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND owner=$3;

-- name: StartEffect :execrows
UPDATE effects SET attempts=attempts+1,backend='running',updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND lease_until>now();

-- name: CompleteBackend :exec
UPDATE effects SET backend=$3,updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND backend='running';

-- name: CancelBackend :exec
UPDATE effects SET backend='cancelled',updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND backend='running' AND cancel_requested=true;

-- name: LoseBackend :exec
UPDATE effects SET backend='missing',updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND state='accepted' AND backend<>'missing';

-- name: SettleEffect :execrows
UPDATE effects SET state='settled',outcome=$3,owner='',lease_until=NULL,updated_at=now()
WHERE session_id=$1 AND effect_id=$2 AND lease_until>now();

-- name: GetEffect :one
SELECT turn_id,generation,state,kind,model_ref,tool_ref,canonical_payload,
  payload_digest,replay_policy,response_policy,placement,owner,lease_token,lease_until,attempts,cancel_requested,cancel_attempt,
  backend,outcome,outcome_payload,failure_code,failure_message,retryable FROM effects
WHERE session_id=$1 AND effect_id=$2;

-- name: GetEffectForUpdate :one
SELECT turn_id,generation,state,kind,model_ref,tool_ref,canonical_payload,
  payload_digest,replay_policy,response_policy,placement,owner,lease_token,lease_until,attempts,cancel_requested,cancel_attempt,
  backend,outcome,outcome_payload,failure_code,failure_message,retryable FROM effects
WHERE session_id=$1 AND effect_id=$2 FOR UPDATE;
