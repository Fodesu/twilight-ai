package storage

import (
	"context"

	"github.com/felinics/twilight/agentcore/session"
)

// SessionTitle is presentation metadata independent of a turn's frozen preset.
type SessionTitle struct {
	Title    string `json:"title"`
	Revision uint64 `json:"revision"`
}

type Titles struct{ Records Records }

func (s Titles) Get(ctx context.Context, id session.SessionID) (SessionTitle, error) {
	var value SessionTitle
	err := transact(ctx, s.Records, "session-titles", id, func(v *SessionTitle, _ bool) (bool, error) {
		value = *v
		return false, nil
	})
	return value, err
}

// Put conditionally replaces a title when expected is provided. A generated
// title cannot overwrite a manual edit made while the provider was running.
func (s Titles) Put(ctx context.Context, id session.SessionID, title string, expected *uint64) (SessionTitle, error) {
	var value SessionTitle
	err := transact(ctx, s.Records, "session-titles", id, func(v *SessionTitle, _ bool) (bool, error) {
		if expected != nil && v.Revision != *expected {
			value = *v
			return false, nil
		}
		v.Title = title
		v.Revision++
		value = *v
		return true, nil
	})
	return value, err
}
