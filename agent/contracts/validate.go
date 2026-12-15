package contracts

import (
	"fmt"
	"unicode"

	commonv1 "github.com/felinics/twilight/agent/gen/twilight/agent/common/v1"
	effectv1 "github.com/felinics/twilight/agent/gen/twilight/agent/effect/v1"
)

const maxPayloadBytes = 4 * 1024 * 1024

// ValidateCommandKey checks the identity and generation of a command.
func ValidateCommandKey(key *commonv1.CommandKey) error {
	if key == nil {
		return fmt.Errorf("%w: command key is required", ErrInvalidArgument)
	}
	for name, value := range map[string]string{"session_id": key.SessionId, "command_id": key.CommandId, "turn_id": key.TurnId} {
		if err := validateID(name, value); err != nil {
			return err
		}
	}
	if key.Generation == 0 {
		return fmt.Errorf("%w: generation must be positive", ErrInvalidArgument)
	}
	return nil
}

// ValidateEffectKey checks the identity and generation of an effect.
func ValidateEffectKey(key *commonv1.EffectKey) error {
	if key == nil {
		return fmt.Errorf("%w: effect key is required", ErrInvalidArgument)
	}
	for name, value := range map[string]string{"session_id": key.SessionId, "turn_id": key.TurnId, "effect_id": key.EffectId} {
		if err := validateID(name, value); err != nil {
			return err
		}
	}
	if key.Generation == 0 {
		return fmt.Errorf("%w: generation must be positive", ErrInvalidArgument)
	}
	return nil
}

// ValidateAssignment checks a sealed effect without executing it.
func ValidateAssignment(assignment *effectv1.Assignment) error {
	if assignment == nil {
		return fmt.Errorf("%w: assignment is required", ErrInvalidArgument)
	}
	if err := ValidateEffectKey(assignment.Key); err != nil {
		return err
	}
	if err := validateID("payload_digest", assignment.PayloadDigest); err != nil {
		return err
	}
	if len(assignment.CanonicalPayload) == 0 {
		return fmt.Errorf("%w: canonical_payload is required", ErrInvalidArgument)
	}
	if len(assignment.CanonicalPayload) > maxPayloadBytes {
		return fmt.Errorf("%w: canonical_payload exceeds 4 MiB", ErrResourceExhausted)
	}
	if assignment.ReplayPolicy == effectv1.ReplayPolicy_REPLAY_POLICY_UNSPECIFIED {
		return fmt.Errorf("%w: replay_policy is required", ErrInvalidArgument)
	}
	switch assignment.Kind {
	case effectv1.AssignmentKind_ASSIGNMENT_KIND_MODEL:
		return validateID("model_ref", assignment.ModelRef)
	case effectv1.AssignmentKind_ASSIGNMENT_KIND_TOOL:
		if err := validateID("tool_ref", assignment.ToolRef); err != nil {
			return err
		}
		if assignment.ResponsePolicy == effectv1.ResponsePolicy_RESPONSE_POLICY_UNSPECIFIED {
			return fmt.Errorf("%w: response_policy is required for tools", ErrInvalidArgument)
		}
		if assignment.Placement == effectv1.ToolPlacement_TOOL_PLACEMENT_UNSPECIFIED {
			return fmt.Errorf("%w: placement is required for tools", ErrInvalidArgument)
		}
		return nil
	default:
		return fmt.Errorf("%w: assignment kind is required", ErrInvalidArgument)
	}
}

func validateID(name, value string) error {
	if value == "" || len(value) > 256 {
		return fmt.Errorf("%w: %s must contain 1..256 bytes", ErrInvalidArgument, name)
	}
	for _, r := range value {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: %s contains whitespace or control characters", ErrInvalidArgument, name)
		}
	}
	return nil
}
