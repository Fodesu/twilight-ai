package localapp

import (
	"fmt"
	"maps"
	"strings"

	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/module"
	"github.com/felinics/twilight/agentcore/turn"
	"github.com/felinics/twilight/agentcore/turn/sessionstore"
)

const entryTurnCompleted chatlog.EntryKind = "turn_completed"
const entryTurnFailed chatlog.EntryKind = "turn_failed"

type turnCompletion struct {
	Activity turnActivity    `json:"activity"`
	Position ledger.Position `json:"position"`
}

type turnFailure struct {
	Message  string          `json:"message"`
	Position ledger.Position `json:"position"`
}

type turnHistory struct {
	Current   turnActivity                   `json:"current"`
	Completed map[turn.TurnID]turnCompletion `json:"completed"`
	Failures  map[turn.TurnID]turnFailure    `json:"failures,omitempty"`
}

// Rebuild timing and order from existing turn facts, including sessions created
// before completion rows were introduced. No presentation strings are stored.
var turnHistoryProjection = module.ProjectionDefinition{
	ID: "agent/activity/history", Version: 1,
	Consumes:   activityEvents,
	Initial:    func() (any, error) { return turnHistory{}, nil },
	StateCodec: module.JSONStateCodec[turnHistory]{},
	Apply: func(state any, decoded module.DecodedEvent) (any, error) {
		history, ok := state.(turnHistory)
		if !ok {
			return nil, fmt.Errorf("turn history: state is %T", state)
		}
		current, err := applyActivity(history.Current, decoded)
		if err != nil {
			return nil, err
		}
		history.Current = current.(turnActivity)
		if event, ok := decoded.Value.(sessionstore.Event); ok {
			if ended, ok := event.Fact.(turn.TurnEnded); ok {
				history.Completed = maps.Clone(history.Completed)
				if history.Completed == nil {
					history.Completed = make(map[turn.TurnID]turnCompletion)
				}
				history.Completed[event.TurnID] = turnCompletion{
					Activity: history.Current, Position: decoded.Position,
				}
				if failed, ok := ended.End.(turn.TurnFailedEnd); ok && strings.TrimSpace(failed.Failure.Message) != "" {
					history.Failures = maps.Clone(history.Failures)
					if history.Failures == nil {
						history.Failures = make(map[turn.TurnID]turnFailure)
					}
					history.Failures[event.TurnID] = turnFailure{
						Message: failed.Failure.Message, Position: decoded.Position,
					}
				}
			}
		}
		return history, nil
	},
}
