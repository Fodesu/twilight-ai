package machine

import "context"

// AdvanceFunc resumes work for one Session.
type AdvanceFunc func(context.Context, string) error

// Machine coalesces wake requests into Session activations.
type Machine struct {
	wake    chan string
	advance AdvanceFunc
}

func NewMachine(buffer int, advance AdvanceFunc) *Machine {
	if buffer <= 0 {
		buffer = 128
	}
	return &Machine{wake: make(chan string, buffer), advance: advance}
}

// Wake records a wake hint without blocking the caller on Advance.
func (m *Machine) Wake(ctx context.Context, sessionID string) error {
	select {
	case m.wake <- sessionID:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	default:
		return nil
	}
}

// Run advances woken Sessions until the context is cancelled.
func (m *Machine) Run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return nil
		case sessionID := <-m.wake:
			if err := m.advance(ctx, sessionID); err != nil {
				return err
			}
		}
	}
}
