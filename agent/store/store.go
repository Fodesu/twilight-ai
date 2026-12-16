// Package store defines durable state used by distributed agent services.
package store

import (
	"errors"
	"time"
)

var (
	ErrNotFound          = errors.New("store: not found")
	ErrConflict          = errors.New("store: conflict")
	ErrStateConflict     = errors.New("store: state conflict")
	ErrStaleGeneration   = errors.New("store: stale generation")
	ErrSessionStopped    = errors.New("store: session stopped")
	ErrOutcomeNotReady   = errors.New("store: outcome not ready")
	ErrOwnershipLost     = errors.New("store: ownership lost")
	ErrResourceExhausted = errors.New("store: resource exhausted")
)

type SessionStatus string
type CommandStatus string
type ApprovalStatus string
type EffectOutcome string
type ExecutionState string
type AttachmentState string
type BackendState string
type AssignmentKind string
type ReplayPolicy string
type ResponsePolicy string
type ToolPlacement string
type WaitKind string
type WaitStatus string

const (
	SessionRunning SessionStatus = "running"
	SessionStopped SessionStatus = "stopped"

	CommandAccepted   CommandStatus = "accepted"
	CommandActive     CommandStatus = "active"
	CommandCancelling CommandStatus = "cancelling"
	CommandSucceeded  CommandStatus = "succeeded"
	CommandFailed     CommandStatus = "failed"
	CommandCancelled  CommandStatus = "cancelled"

	ApprovalPending   ApprovalStatus = "pending"
	ApprovalApproved  ApprovalStatus = "approved"
	ApprovalRejected  ApprovalStatus = "rejected"
	ApprovalWithdrawn ApprovalStatus = "withdrawn"
	ApprovalAnswered  ApprovalStatus = "answered"
	ApprovalExpired   ApprovalStatus = "expired"

	OutcomeSucceeded EffectOutcome = "succeeded"
	OutcomeFailed    EffectOutcome = "failed"
	OutcomeCancelled EffectOutcome = "cancelled"
	OutcomeUnknown   EffectOutcome = "unknown"
	OutcomeAborted   EffectOutcome = "aborted"
	OutcomeRejected  EffectOutcome = "rejected"
	OutcomeAnswered  EffectOutcome = "answered"

	ExecutionMissing  ExecutionState = "missing"
	ExecutionAccepted ExecutionState = "accepted"
	ExecutionSettled  ExecutionState = "settled"
	ExecutionAborted  ExecutionState = "aborted"

	AttachmentActive   AttachmentState = "active"
	AttachmentTerminal AttachmentState = "terminal"
	AttachmentOrphaned AttachmentState = "orphaned"
	AttachmentMissing  AttachmentState = "missing"
	AttachmentAborted  AttachmentState = "aborted"

	BackendMissing   BackendState = "missing"
	BackendRunning   BackendState = "running"
	BackendSucceeded BackendState = "succeeded"
	BackendFailed    BackendState = "failed"
	BackendCancelled BackendState = "cancelled"

	AssignmentModel AssignmentKind = "model"
	AssignmentTool  AssignmentKind = "tool"

	ReplayAllowed   ReplayPolicy = "allowed"
	ReplayForbidden ReplayPolicy = "forbidden"
	ReplayUnknown   ReplayPolicy = "unknown"

	DirectExecution   ResponsePolicy = "direct_execution"
	ApprovalRequired  ResponsePolicy = "approval_required"
	UserInputRequired ResponsePolicy = "user_input_required"

	PlacementProcess   ToolPlacement = "process"
	PlacementWorkspace ToolPlacement = "workspace"

	WaitApproval WaitKind = "approval"
	WaitQuestion WaitKind = "question"

	WaitPending   WaitStatus = "pending"
	WaitAnswered  WaitStatus = "answered"
	WaitRejected  WaitStatus = "rejected"
	WaitWithdrawn WaitStatus = "withdrawn"
	WaitExpired   WaitStatus = "expired"
)

type CommandKey struct {
	SessionID  string
	CommandID  string
	TurnID     string
	Generation uint64
}

type EffectKey struct {
	SessionID  string
	TurnID     string
	EffectID   string
	Generation uint64
}

type Session struct {
	ID         string
	Generation uint64
	Status     SessionStatus
}

type MachineLease struct {
	SessionID  string
	MachineID  string
	Generation uint64
	LeaseToken uint64
	LeaseUntil time.Time
}

type Command struct {
	Key            CommandKey
	Status         CommandStatus
	Text           string
	EffectID       string
	EffectOutcome  EffectOutcome
	ApprovalID     string
	ApprovalStatus ApprovalStatus
}

type OutboxMessage struct {
	SessionID string
	CommandID string
	State     string
	Payload   []byte
}

type DomainEvent struct {
	ID            string
	SessionID     string
	Sequence      uint64
	Generation    uint64
	CommandID     string
	TurnID        string
	EffectID      string
	Type          string
	EffectOutcome EffectOutcome
	ApprovalID    string
	Approval      ApprovalStatus
	Payload       []byte
	OccurredAt    time.Time
}

type EventPage struct {
	Events            []DomainEvent
	NextSequence      uint64
	HasMore           bool
	SessionGeneration uint64
}

type Assignment struct {
	Key              EffectKey
	Kind             AssignmentKind
	ModelRef         string
	ToolRef          string
	CanonicalPayload []byte
	PayloadDigest    string
	Replay           ReplayPolicy
	Response         ResponsePolicy
	Placement        ToolPlacement
}

type Approval struct {
	ID         string
	TurnID     string
	Generation uint64
	Status     ApprovalStatus
}

type Wait struct {
	ID              string
	SessionID       string
	TurnID          string
	Generation      uint64
	Kind            WaitKind
	Status          WaitStatus
	RequestPayload  []byte
	ResponsePayload []byte
	ExpiresAt       time.Time
	ResolvedAt      time.Time
}

type Outcome struct {
	Result         EffectOutcome
	Payload        []byte
	FailureCode    string
	FailureMessage string
	Retryable      bool
}

type Execution struct {
	Key             EffectKey
	State           ExecutionState
	Attachment      AttachmentState
	LeaseToken      uint64
	Owner           string
	Attempts        uint32
	CancelRequested bool
	CancelAttempt   uint32
	Backend         BackendState
	Assignment      Assignment
	Outcome         *Outcome
}

type SubmitCommandParams struct {
	Key  CommandKey
	Text string
}

type CompleteCommandParams struct {
	Key CommandKey
}
