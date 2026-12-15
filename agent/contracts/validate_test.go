package contracts

import (
	"testing"

	commonv1 "github.com/felinics/twilight/agent/gen/twilight/agent/common/v1"
	effectv1 "github.com/felinics/twilight/agent/gen/twilight/agent/effect/v1"
)

func TestValidateCommandKey(t *testing.T) {
	valid := &commonv1.CommandKey{SessionId: "s1", CommandId: "c1", TurnId: "t1", Generation: 1}
	cases := []struct {
		name    string
		key     *commonv1.CommandKey
		wantErr bool
	}{
		{"valid", valid, false},
		{"nil", nil, true},
		{"session", &commonv1.CommandKey{CommandId: "c1", TurnId: "t1", Generation: 1}, true},
		{"command", &commonv1.CommandKey{SessionId: "s1", TurnId: "t1", Generation: 1}, true},
		{"turn", &commonv1.CommandKey{SessionId: "s1", CommandId: "c1", Generation: 1}, true},
		{"generation", &commonv1.CommandKey{SessionId: "s1", CommandId: "c1", TurnId: "t1"}, true},
		{"whitespace", &commonv1.CommandKey{SessionId: "s 1", CommandId: "c1", TurnId: "t1", Generation: 1}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateCommandKey(tc.key); (err != nil) != tc.wantErr {
				t.Fatalf("ValidateCommandKey() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateEffectKey(t *testing.T) {
	cases := []struct {
		name    string
		key     *commonv1.EffectKey
		wantErr bool
	}{
		{"valid", &commonv1.EffectKey{SessionId: "s1", TurnId: "t1", EffectId: "e1", Generation: 1}, false},
		{"nil", nil, true},
		{"session", &commonv1.EffectKey{TurnId: "t1", EffectId: "e1", Generation: 1}, true},
		{"turn", &commonv1.EffectKey{SessionId: "s1", EffectId: "e1", Generation: 1}, true},
		{"effect", &commonv1.EffectKey{SessionId: "s1", TurnId: "t1", Generation: 1}, true},
		{"generation", &commonv1.EffectKey{SessionId: "s1", TurnId: "t1", EffectId: "e1"}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateEffectKey(tc.key); (err != nil) != tc.wantErr {
				t.Fatalf("ValidateEffectKey() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}

func TestValidateAssignment(t *testing.T) {
	model := &effectv1.Assignment{
		Key:  &commonv1.EffectKey{SessionId: "s1", TurnId: "t1", EffectId: "e1", Generation: 1},
		Kind: effectv1.AssignmentKind_ASSIGNMENT_KIND_MODEL, ModelRef: "model/one",
		CanonicalPayload: []byte(`{"input":"hello"}`), PayloadDigest: "sha256:test",
		ReplayPolicy: effectv1.ReplayPolicy_REPLAY_POLICY_ALLOWED,
	}
	tool := &effectv1.Assignment{
		Key:  &commonv1.EffectKey{SessionId: "s1", TurnId: "t1", EffectId: "e2", Generation: 1},
		Kind: effectv1.AssignmentKind_ASSIGNMENT_KIND_TOOL, ToolRef: "tool/shell/v1",
		CanonicalPayload: []byte(`{"command":"pwd"}`), PayloadDigest: "sha256:test",
		ReplayPolicy:   effectv1.ReplayPolicy_REPLAY_POLICY_FORBIDDEN,
		ResponsePolicy: effectv1.ResponsePolicy_RESPONSE_POLICY_APPROVAL_REQUIRED,
		Placement:      effectv1.ToolPlacement_TOOL_PLACEMENT_WORKSPACE,
	}
	cases := []struct {
		name       string
		assignment *effectv1.Assignment
		wantErr    bool
	}{
		{"model", model, false},
		{"tool", tool, false},
		{"nil", nil, true},
		{"kind", &effectv1.Assignment{Key: model.Key, CanonicalPayload: model.CanonicalPayload, PayloadDigest: model.PayloadDigest, ReplayPolicy: model.ReplayPolicy}, true},
		{"model ref", &effectv1.Assignment{Key: model.Key, Kind: model.Kind, CanonicalPayload: model.CanonicalPayload, PayloadDigest: model.PayloadDigest, ReplayPolicy: model.ReplayPolicy}, true},
		{"payload", &effectv1.Assignment{Key: model.Key, Kind: model.Kind, ModelRef: model.ModelRef, PayloadDigest: model.PayloadDigest, ReplayPolicy: model.ReplayPolicy}, true},
		{"digest", &effectv1.Assignment{Key: model.Key, Kind: model.Kind, ModelRef: model.ModelRef, CanonicalPayload: model.CanonicalPayload, ReplayPolicy: model.ReplayPolicy}, true},
		{"replay", &effectv1.Assignment{Key: model.Key, Kind: model.Kind, ModelRef: model.ModelRef, CanonicalPayload: model.CanonicalPayload, PayloadDigest: model.PayloadDigest}, true},
		{"tool ref", &effectv1.Assignment{Key: tool.Key, Kind: tool.Kind, CanonicalPayload: tool.CanonicalPayload, PayloadDigest: tool.PayloadDigest, ReplayPolicy: tool.ReplayPolicy, ResponsePolicy: tool.ResponsePolicy, Placement: tool.Placement}, true},
		{"response policy", &effectv1.Assignment{Key: tool.Key, Kind: tool.Kind, ToolRef: tool.ToolRef, CanonicalPayload: tool.CanonicalPayload, PayloadDigest: tool.PayloadDigest, ReplayPolicy: tool.ReplayPolicy, Placement: tool.Placement}, true},
		{"placement", &effectv1.Assignment{Key: tool.Key, Kind: tool.Kind, ToolRef: tool.ToolRef, CanonicalPayload: tool.CanonicalPayload, PayloadDigest: tool.PayloadDigest, ReplayPolicy: tool.ReplayPolicy, ResponsePolicy: tool.ResponsePolicy}, true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := ValidateAssignment(tc.assignment); (err != nil) != tc.wantErr {
				t.Fatalf("ValidateAssignment() error = %v, wantErr %v", err, tc.wantErr)
			}
		})
	}
}
