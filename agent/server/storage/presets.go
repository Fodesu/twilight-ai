package storage

import (
	"context"
	"fmt"

	"github.com/felinics/twilight/agentcore/preset"
)

// Presets keeps every digest-addressed decision identity across restarts.
type Presets struct{ Records }
type presetRecord struct {
	Ref   preset.PresetRef   `json:"ref"`
	Value preset.AgentPreset `json:"value"`
}

func (s Presets) Register(id preset.PresetID, p preset.AgentPreset) (preset.PresetRef, error) {
	memory := preset.NewMemory()
	ref, err := memory.Register(id, p)
	if err != nil {
		return ref, err
	}
	err = transact(context.Background(), s.Records, "presets", ref, func(r *presetRecord, _ bool) (bool, error) { *r = presetRecord{ref, p}; return true, nil })
	return ref, err
}
func (s Presets) Resolve(ref preset.PresetRef) (p preset.AgentPreset, err error) {
	err = transact(context.Background(), s.Records, "presets", ref, func(r *presetRecord, exists bool) (bool, error) {
		if !exists {
			return false, fmt.Errorf("%w: %s", preset.ErrUnavailable, ref.ID)
		}
		digest, e := preset.DigestPreset(&r.Value)
		if e != nil {
			return false, e
		}
		if digest != ref.Digest {
			return false, fmt.Errorf("preset digest mismatch")
		}
		p = r.Value
		return false, nil
	})
	return
}
