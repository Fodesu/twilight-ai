package storage

import (
	"context"

	"github.com/felinics/twilight/agentcore/session"
)

// SessionSettings selects the preset for the next turn. Started turns retain
// their frozen preset, including after a daemon restart.
type SessionSettings struct {
	Model          string `json:"model"`
	Effort         string `json:"effort,omitempty"`
	PermissionMode string `json:"permissionMode,omitempty"`
}

type Settings struct{ Records Records }

func (s Settings) Get(ctx context.Context, id session.SessionID) (SessionSettings, error) {
	var value SessionSettings
	err := transact(ctx, s.Records, "session-settings", id, func(v *SessionSettings, _ bool) (bool, error) {
		value = *v
		return false, nil
	})
	return value, err
}
func (s Settings) Put(ctx context.Context, id session.SessionID, value SessionSettings) error {
	return transact(ctx, s.Records, "session-settings", id, func(v *SessionSettings, _ bool) (bool, error) {
		*v = value
		return true, nil
	})
}
