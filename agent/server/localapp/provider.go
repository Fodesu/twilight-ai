package localapp

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/felinics/twilight/agent/config"
	"github.com/felinics/twilight/agentcore/testutil/local"
	"github.com/felinics/twilight/provider/anthropic/messages"
	"github.com/felinics/twilight/provider/openai/completions"
	"github.com/felinics/twilight/provider/openai/responses"
	"github.com/felinics/twilight/sdk"
)

// ProviderFromEnv binds Twilight's existing providers. Credentials stay in
// provider clients and are excluded from the persisted preset identity.
func ProviderFromEnv() (*sdk.Model, error) {
	c := config.Default()
	if err := c.ApplyEnv(); err != nil {
		return nil, err
	}
	return ProviderFromConfig(c, c.Key)
}

func ProviderFromConfig(c config.Config, apiKey string) (*sdk.Model, error) {
	id := c.Model
	if id == "" {
		return nil, nil
	}
	base := c.BaseURL
	switch c.Provider {
	case "", "openai", "openai-responses":
		options := []responses.Option{responses.WithAPIKey(apiKey)}
		if base != "" {
			options = append(options, responses.WithBaseURL(base))
		}
		return responses.New(options...).ChatModel(id), nil
	case "openai-completions":
		options := []completions.Option{completions.WithAPIKey(apiKey)}
		if base != "" {
			options = append(options, completions.WithBaseURL(base))
		}
		return completions.New(options...).ChatModel(id), nil
	case "anthropic":
		options := []messages.Option{messages.WithAPIKey(apiKey)}
		if base != "" {
			options = append(options, messages.WithBaseURL(base))
		}
		return messages.New(options...).ChatModel(id), nil
	default:
		return nil, fmt.Errorf("unsupported provider %q", c.Provider)
	}
}

// Model identities in Agent Core include connection semantics. The SDK
// receives the provider's own configured model ID at invocation time.
type boundModel struct{ Model local.ModelInvoker }

func (b boundModel) Generate(ctx context.Context, req sdk.Request) (sdk.ModelResult, error) {
	req.Model = ""
	return b.Model.Generate(ctx, req)
}

type boundStreamingModel struct {
	boundModel
	stream local.StreamingModelInvoker
}

func (b boundStreamingModel) Stream(ctx context.Context, req sdk.Request) (sdk.ModelStream, error) {
	req.Model = ""
	return b.stream.Stream(ctx, req)
}
func bindModel(invoker local.ModelInvoker) local.ModelInvoker {
	bound := boundModel{invoker}
	if stream, ok := invoker.(local.StreamingModelInvoker); ok {
		return boundStreamingModel{bound, stream}
	}
	return bound
}

// ProviderCacheIdentity partitions discovery by endpoint and credential without
// persisting either value. Changing the selected model retains the same cache.
func ProviderCacheIdentity(c config.Config, apiKey string) string {
	raw, _ := json.Marshal([]string{c.Provider, c.BaseURL, apiKey})
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}
