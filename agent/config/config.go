// Package config defines the shared on-disk settings used by agentd and the CLI.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"strings"
)

type Config struct {
	Provider      string `json:"provider"`
	Model         string `json:"model"`
	BaseURL       string `json:"base_url"`
	RPC           string `json:"rpc"`
	Listen        string `json:"listen"`
	DataDir       string `json:"data_dir"`
	Workspace     string `json:"workspace"`
	ContextWindow int    `json:"context_window"`
}

func Default() Config {
	return Config{Provider: "openai-responses", RPC: "http://127.0.0.1:7337", Listen: "127.0.0.1:7337", Workspace: ".", ContextWindow: 128000}
}

func DefaultPath() (string, error) {
	if path := os.Getenv("TWILIGHT_AGENT_CONFIG"); path != "" {
		return path, nil
	}
	root := os.Getenv("XDG_CONFIG_HOME")
	if root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		root = filepath.Join(home, ".config")
	}
	return filepath.Join(root, "twilight", "config.json"), nil
}

// Load permits an absent default configuration. An explicit path must exist.
func Load(path string, explicit bool) (Config, error) {
	c := Default()
	err := readJSON(path, &c)
	if errors.Is(err, os.ErrNotExist) && !explicit {
		// Preserve the identity used by environment-only installations before
		// configuration files were introduced. Empty selects Responses too.
		c.Provider = ""
		return c, nil
	}
	if err != nil {
		return c, fmt.Errorf("read config %s: %w", path, err)
	}
	return c, nil
}

func (c *Config) ApplyEnv() {
	for name, target := range map[string]*string{
		"TWILIGHT_AGENT_PROVIDER": &c.Provider,
		"TWILIGHT_AGENT_MODEL":    &c.Model,
		"TWILIGHT_AGENT_BASE_URL": &c.BaseURL,
		"TWILIGHT_AGENT_RPC":      &c.RPC,
		"TWILIGHT_AGENT_HOME":     &c.DataDir,
	} {
		if value, ok := os.LookupEnv(name); ok {
			*target = value
		}
	}
}

func CanonicalProvider(provider string) (string, error) {
	switch provider {
	case "", "openai", "openai-responses":
		return "openai-responses", nil
	case "openai-completions", "anthropic":
		return provider, nil
	default:
		return "", fmt.Errorf("unsupported provider %q", provider)
	}
}

func (c Config) Validate() error {
	if _, err := CanonicalProvider(c.Provider); err != nil {
		return err
	}
	if c.ContextWindow <= 0 {
		return errors.New("context_window must be positive")
	}
	for name, address := range map[string]string{"base_url": c.BaseURL, "rpc": c.RPC} {
		if address == "" && name == "base_url" {
			continue
		}
		u, err := url.Parse(address)
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
			return errors.New("base_url and rpc must be HTTP(S) URLs without credentials, query, or fragment")
		}
	}
	return nil
}

func (c Config) CredentialID() string {
	provider, _ := CanonicalProvider(c.Provider)
	base := strings.TrimRight(c.BaseURL, "/")
	if base == "" {
		base = "https://api.openai.com/v1"
		if provider == "anthropic" {
			base = "https://api.anthropic.com/v1"
		}
	}
	return provider + "|" + base
}

func (c Config) CredentialEnv() string {
	if c.Provider == "anthropic" {
		return "ANTHROPIC_API_KEY"
	}
	return "OPENAI_API_KEY"
}

// APIKey resolves credentials for this provider connection only.
func (c Config) APIKey(configPath string) (string, error) {
	if key, ok := os.LookupEnv(c.CredentialEnv()); ok {
		return key, nil
	}
	var saved struct {
		Credentials map[string]string `json:"credentials"`
	}
	path := filepath.Join(filepath.Dir(configPath), "credentials.json")
	err := readJSON(path, &saved)
	if errors.Is(err, os.ErrNotExist) {
		return "", nil
	}
	if err != nil {
		// Decoder errors can contain secret values. Report only the file path.
		return "", fmt.Errorf("invalid credentials file %s", path)
	}
	return saved.Credentials[c.CredentialID()], nil
}

func readJSON(path string, target any) error {
	raw, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return err
	}
	if fields == nil {
		return errors.New("expected a JSON object")
	}
	for _, value := range fields {
		if bytes.Equal(bytes.TrimSpace(value), []byte("null")) {
			return errors.New("configuration fields cannot be null")
		}
	}
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.DisallowUnknownFields()
	return decoder.Decode(target)
}
