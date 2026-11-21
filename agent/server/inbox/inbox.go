// Package inbox records ordered client requests before session execution.
package inbox

import (
	"context"
	"errors"
	"fmt"
	"slices"

	"github.com/felinics/twilight/agentcore/chatlog"
	"github.com/felinics/twilight/agentcore/ledger"
	"github.com/felinics/twilight/agentcore/module"
	"github.com/felinics/twilight/agentcore/session"
	"github.com/felinics/twilight/agentcore/session/unit"
	"github.com/felinics/twilight/agentcore/session/writer"
)

type Kind string
type Status string

const (
	Message    Kind   = "message"
	Compact    Kind   = "compact"
	Queued     Status = "queued"
	Dispatched Status = "dispatched"
	Cancelled  Status = "cancelled"
	Failed     Status = "failed"
)

type Request struct {
	ID        string            `json:"id"`
	Kind      Kind              `json:"kind"`
	Text      string            `json:"text,omitempty"`
	Placement chatlog.Placement `json:"placement,omitempty"`
}

func (r Request) Key() string { return string(r.Kind) + "/" + r.ID }

type Item struct {
	Request
	Status   Status          `json:"status"`
	Position ledger.Position `json:"position"`
	Error    string          `json:"error,omitempty"`
}

type State struct {
	Receipts map[string]Item `json:"receipts"`
	Pending  []string        `json:"pending"`
	Error    string          `json:"error,omitempty"`
}

func (s State) Items() []Item {
	items := make([]Item, 0, len(s.Pending))
	for _, key := range s.Pending {
		items = append(items, s.Receipts[key])
	}
	return items
}

type settled struct {
	Key    string `json:"key"`
	Status Status `json:"status"`
	Error  string `json:"error,omitempty"`
}

const submittedType ledger.EventType = "agent/inbox/submitted"
const settledType ledger.EventType = "agent/inbox/settled"

var stream = module.StreamDefinition{Domain: "agent-inbox", Inheritance: module.Own}

func validRequest(r *Request) error {
	if r.ID == "" {
		return errors.New("inbox: request ID is required")
	}
	switch r.Kind {
	case Message:
		if r.Text == "" || !r.Placement.Valid() {
			return errors.New("inbox: message and placement are required")
		}
	case Compact:
		if r.Text != "" {
			return errors.New("inbox: compact request cannot contain message text")
		}
	default:
		return errors.New("inbox: unknown request kind")
	}
	return nil
}

var Projection = module.ProjectionDefinition{
	ID: "agent/inbox/requests", Version: 1,
	Consumes:            []ledger.EventType{submittedType, settledType},
	InheritanceOverride: module.InheritNone,
	Initial:             func() (any, error) { return State{Receipts: map[string]Item{}}, nil },
	StateCodec:          module.JSONStateCodec[State]{},
	Apply: func(value any, event module.DecodedEvent) (any, error) {
		state := value.(State)
		receipts := make(map[string]Item, len(state.Receipts)+1)
		for key, item := range state.Receipts {
			receipts[key] = item
		}
		state.Receipts = receipts
		switch fact := event.Value.(type) {
		case Request:
			key := fact.Key()
			if _, exists := receipts[key]; exists {
				return nil, errors.New("inbox: duplicate request")
			}
			receipts[key] = Item{Request: fact, Status: Queued, Position: event.Position}
			state.Pending = append(slices.Clone(state.Pending), key)
			state.Error = ""
		case settled:
			item, exists := receipts[fact.Key]
			if !exists || item.Status != Queued {
				return nil, errors.New("inbox: request is not queued")
			}
			item.Status = fact.Status
			item.Error = fact.Error
			receipts[fact.Key] = item
			state.Pending = slices.DeleteFunc(slices.Clone(state.Pending), func(key string) bool { return key == fact.Key })
			if fact.Error != "" {
				state.Error = fact.Error
			}
		}
		return state, nil
	},
}

var Module = module.ModuleDescriptor{
	Source: "agent", ID: "inbox", Streams: []module.StreamDefinition{stream},
	Events: []module.EventDefinition{
		{Type: submittedType, Domain: stream.Domain, Codecs: map[module.PayloadVersion]module.PayloadCodec{1: module.JSONCodec[Request]{Check: validRequest}}},
		{Type: settledType, Domain: stream.Domain, Codecs: map[module.PayloadVersion]module.PayloadCodec{1: module.JSONCodec[settled]{Check: func(f *settled) error {
			if f.Key == "" || (f.Status != Dispatched && f.Status != Cancelled && f.Status != Failed) {
				return errors.New("inbox: invalid settlement")
			}
			return nil
		}}}},
	},
	Projections: []module.ProjectionDefinition{Projection},
}

func Read(ctx context.Context, reader session.ProjectionReader, sid session.SessionID) (State, ledger.Head, error) {
	value, head, err := reader.Load(ctx, sid, Projection.ID, Projection.Version)
	if err != nil {
		return State{}, head, err
	}
	return value.(State), head, nil
}

func Submit(request Request) unit.Part {
	return unit.PartFunc(func(_ context.Context, view writer.View, now int64) ([]writer.TypedBatch, error) {
		value, err := view.Projection(Projection.ID, Projection.Version)
		if err != nil {
			return nil, err
		}
		if previous, exists := value.(State).Receipts[request.Key()]; exists {
			if previous.Request != request {
				return nil, errors.New("inbox: request ID was reused with different content")
			}
			return nil, nil
		}
		return []writer.TypedBatch{{Domain: stream.Ref(""), Events: []writer.TypedEvent{{Type: submittedType, RecordedAtUnixMilli: now, Value: request}}}}, nil
	})
}

func Settle(key string, status Status, message string) unit.Part {
	return unit.PartFunc(func(_ context.Context, view writer.View, now int64) ([]writer.TypedBatch, error) {
		value, err := view.Projection(Projection.ID, Projection.Version)
		if err != nil {
			return nil, err
		}
		item, exists := value.(State).Receipts[key]
		if !exists || item.Status != Queued {
			return nil, fmt.Errorf("inbox: %s is not queued", key)
		}
		return []writer.TypedBatch{{Domain: stream.Ref(""), Events: []writer.TypedEvent{{Type: settledType, RecordedAtUnixMilli: now, Value: settled{Key: key, Status: status, Error: message}}}}}, nil
	})
}
