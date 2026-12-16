package machine

import (
	"context"
	"errors"
	"time"

	"github.com/felinics/twilight/agent/store"
)

// AdvanceFunc resumes work for one Session.
type AdvanceFunc func(context.Context, string) error

// MachineLeaseStore owns Session activation leases.
type MachineLeaseStore interface {
	GetSession(context.Context, string) (store.Session, error)
	AcquireMachine(context.Context, string, string, uint64, int) (store.MachineLease, error)
	ReleaseMachine(context.Context, string, string, uint64) error
}

// Machine coalesces wake requests into Session activations.
type Machine struct {
	wake          chan string
	advance       AdvanceFunc
	leases        MachineLeaseStore
	machineID     string
	leaseDuration time.Duration
}

func NewMachine(buffer int, advance AdvanceFunc) *Machine {
	if buffer <= 0 {
		buffer = 128
	}
	return &Machine{wake: make(chan string, buffer), advance: advance}
}

func NewMachineWithLeases(machineID string, leases MachineLeaseStore, buffer int, leaseDuration time.Duration, advance AdvanceFunc) *Machine {
	machine := NewMachine(buffer, advance)
	machine.leases = leases
	machine.machineID = machineID
	machine.leaseDuration = leaseDuration
	return machine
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
			if err := m.activateAndAdvance(ctx, sessionID); err != nil {
				return err
			}
		}
	}
}

func (m *Machine) activateAndAdvance(ctx context.Context, sessionID string) error {
	if m.leases == nil {
		return m.advance(ctx, sessionID)
	}
	session, err := m.leases.GetSession(ctx, sessionID)
	if err != nil {
		return err
	}
	duration := m.leaseDuration
	if duration <= 0 {
		duration = 30 * time.Second
	}
	lease, err := m.leases.AcquireMachine(ctx, sessionID, m.machineID, session.Generation, int(duration/time.Second))
	if err != nil {
		if errors.Is(err, store.ErrOwnershipLost) {
			return nil
		}
		return err
	}
	defer func() { _ = m.leases.ReleaseMachine(ctx, sessionID, lease.MachineID, lease.LeaseToken) }()
	return m.advance(ctx, sessionID)
}
