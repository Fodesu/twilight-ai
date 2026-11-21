package localapp

import (
	"fmt"
	"slices"
	"strings"

	"github.com/felinics/twilight/agentcore/compaction"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/module"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/sessionstore"
)

// turnActivity is a derived view of the latest turn or manual compaction. Ledger timestamps keep
// elapsed time and completion time stable across reconnects and process restarts.
type turnActivity struct {
	TurnID               turn.TurnID   `json:"turnId"`
	CompactID            compaction.ID `json:"compactId,omitempty"`
	StartedAtUnixMilli   int64         `json:"startedAtUnixMilli"`
	CompletedAtUnixMilli int64         `json:"completedAtUnixMilli,omitempty"`
	Outcome              string        `json:"outcome,omitempty"`
	Phase                string        `json:"phase"`
	ToolNames            []string      `json:"toolNames,omitempty"`
	StepID               turn.StepID   `json:"stepId,omitempty"`
}

var activityEvents = []ledger.EventType{
	sessionstore.TypeStarted,
	sessionstore.EventType(turn.ModelStepPrepared{}),
	sessionstore.EventType(turn.ToolStepOpened{}),
	sessionstore.EventType(turn.TurnEnded{}),
}

var activityProjection = module.ProjectionDefinition{
	ID: "agent/activity/latest", Version: 2,
	Consumes:   append(slices.Clone(activityEvents), compaction.TypeRequested, compaction.TypeFinished),
	Initial:    func() (any, error) { return turnActivity{}, nil },
	StateCodec: module.JSONStateCodec[turnActivity]{},
	Apply:      applyActivity,
}

var activityModule = module.ModuleDescriptor{
	Source: "agent", ID: "activity",
	Requires: []module.ModuleRequirement{{
		Source: module.SourceTwilight, Module: sessionstore.ModuleID, Events: activityEvents,
	}, {
		Source: module.SourceTwilight, Module: compaction.ModuleID,
		Events: []ledger.EventType{compaction.TypeRequested, compaction.TypeFinished},
	}},
	Projections: []module.ProjectionDefinition{activityProjection, turnHistoryProjection},
}

func applyActivity(state any, decoded module.DecodedEvent) (any, error) {
	activity, ok := state.(turnActivity)
	if !ok {
		return nil, fmt.Errorf("activity: state is %T", state)
	}
	switch fact := decoded.Value.(type) {
	case compaction.RequestedPayload:
		if fact.Request.Preparation == "" {
			return turnActivity{CompactID: fact.Request.ID, StartedAtUnixMilli: decoded.Event.RecordedAtUnixMilli, Phase: "compacting"}, nil
		}
		return activity, nil
	case compaction.FinishedPayload:
		if fact.ID == activity.CompactID {
			activity.CompletedAtUnixMilli = max(activity.StartedAtUnixMilli, decoded.Event.RecordedAtUnixMilli)
			activity.Phase = ""
			activity.Outcome = "completed"
			if fact.Status != compaction.Applied {
				activity.Outcome = "failed"
			}
			if fact.Code == "cancelled" {
				activity.Outcome = "stopped"
			}
		}
		return activity, nil
	}
	event, ok := decoded.Value.(sessionstore.Event)
	if !ok {
		return nil, fmt.Errorf("activity: event is %T", decoded.Value)
	}
	if _, started := event.Fact.(turn.TurnStarted); started {
		return turnActivity{TurnID: event.TurnID, StartedAtUnixMilli: decoded.Event.RecordedAtUnixMilli, Phase: "thinking"}, nil
	}
	// Only the latest turn contributes to this view.
	if event.TurnID != activity.TurnID {
		return activity, nil
	}
	switch fact := event.Fact.(type) {
	case turn.ModelStepPrepared:
		activity.Phase = "thinking"
		activity.ToolNames = nil
		activity.StepID = fact.StepID
	case turn.ToolStepOpened:
		names := make([]string, 0, len(fact.Calls))
		for _, call := range fact.Calls {
			name := strings.TrimSuffix(strings.TrimPrefix(string(call.ToolRef), "local/"), "/v1")
			if !slices.Contains(names, name) {
				names = append(names, name)
			}
		}
		activity.Phase = "tools"
		activity.ToolNames = names
		activity.StepID = fact.StepID
	case turn.TurnEnded:
		activity.CompletedAtUnixMilli = max(activity.StartedAtUnixMilli, decoded.Event.RecordedAtUnixMilli)
		activity.StepID = ""
		activity.Phase = ""
		activity.ToolNames = nil
		switch fact.End.(type) {
		case turn.TurnCompletedEnd:
			activity.Outcome = "completed"
		case turn.TurnStoppedEnd:
			activity.Outcome = "stopped"
		case turn.TurnFailedEnd:
			activity.Outcome = "failed"
		}
	}
	return activity, nil
}
