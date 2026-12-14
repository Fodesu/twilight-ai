// Package config defines the shared on-disk settings used by agentd and the CLI.
package config

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"unicode"
)

type Config struct {
	Provider      string            `json:"provider"`
	Model         string            `json:"model"`
	BaseURL       string            `json:"base_url"`
	Key           string            `json:"key"`
	RPC           string            `json:"rpc"`
	Listen        string            `json:"listen"`
	DataDir       string            `json:"data_dir"`
	Workspace     string            `json:"workspace"`
	ContextWindow int               `json:"context_window"`
	TLS           TLSConfig         `json:"tls"`
	MCPServers    []MCPServerConfig `json:"mcp_servers,omitempty"`
	TUI           TUIConfig         `json:"tui"`
}

type TLSConfig struct {
	Enabled bool `json:"enabled"`
}

type MCPServerConfig struct {
	Name    string            `json:"name"`
	Command string            `json:"command"`
	Args    []string          `json:"args,omitempty"`
	Env     map[string]string `json:"env,omitempty"`
}

type TUIConfig struct {
	Theme          string         `json:"theme,omitempty"`
	StatusPosition StatusPosition `json:"status_position"`
	MouseMode      MouseMode      `json:"mouse_mode"`
	CopyOnSelect   bool           `json:"copy_on_select"`
	StartupSession StartupSession `json:"startup_session"`
}

type StartupSession string

const (
	StartupSessionNew          StartupSession = "new"
	StartupSessionResumeLatest StartupSession = "resume_latest"
)

type MouseMode string

func (m *MouseMode) UnmarshalJSON(data []byte) error {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value != "app" && value != "native" {
		return errors.New("tui.mouse_mode must be app or native")
	}
	*m = MouseMode(value)
	return nil
}

type StatusPosition string

func (p *StatusPosition) UnmarshalJSON(data []byte) error {
	var value string
	if err := json.Unmarshal(data, &value); err != nil {
		return err
	}
	if value != "top" && value != "bottom" {
		return errors.New("tui.status_position must be top or bottom")
	}
	*p = StatusPosition(value)
	return nil
}

func Default() Config {
	return Config{Provider: "openai-responses", RPC: "http://127.0.0.1:7337", Listen: "127.0.0.1:7337", Workspace: ".", ContextWindow: 128000, TLS: TLSConfig{Enabled: true}, TUI: TUIConfig{StatusPosition: "bottom", MouseMode: "app", StartupSession: StartupSessionNew}}
}

func DefaultPath() (string, error) {
	if path := os.Getenv("TWILIGHT_AGENT_CONFIG"); path != "" {
		return path, nil
	}
	dir, err := DefaultDir()
	if err != nil {
		return "", err
	}
	return filepath.Join(dir, "config.json"), nil
}

// DefaultDir keeps configuration and local sessions in the same XDG location
// on every supported operating system.
func DefaultDir() (string, error) {
	root := os.Getenv("XDG_CONFIG_HOME")
	if root == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return "", err
		}
		root = filepath.Join(home, ".config")
	}
	return filepath.Join(root, "twilight"), nil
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
		var typeError *json.UnmarshalTypeError
		if errors.As(err, &typeError) {
			err = fmt.Errorf("invalid type for configuration field %s", typeError.Field)
		}
		return c, fmt.Errorf("read config %s: %w", path, err)
	}
	return c, nil
}

func (c *Config) ApplyEnv() error {
	return c.Resolve(nil)
}

// Resolve applies environment values and explicit flags before expanding
// references. A replaced file value does not need its referenced variables.
func (c *Config) Resolve(overrides map[string]string) error {
	valueFor := func(field, name string) (string, bool) {
		if value, ok := overrides[field]; ok {
			return value, true
		}
		return os.LookupEnv(name)
	}
	// HOME is the existing data-directory override. DATA_DIR is its field-named
	// equivalent and takes precedence when both variables are present.
	if value, ok := os.LookupEnv("TWILIGHT_AGENT_HOME"); ok {
		c.DataDir = value
	}
	for _, field := range []struct {
		name   string
		target *string
	}{
		{"provider", &c.Provider},
		{"model", &c.Model},
		{"base_url", &c.BaseURL},
		{"rpc", &c.RPC},
		{"listen", &c.Listen},
		{"data_dir", &c.DataDir},
		{"workspace", &c.Workspace},
	} {
		if value, ok := valueFor(field.name, "TWILIGHT_AGENT_"+strings.ToUpper(field.name)); ok {
			*field.target = value
		}
		value, err := expandReferences(*field.target, field.name)
		if err != nil {
			return err
		}
		*field.target = value
	}
	if key, ok := c.environmentKey(); ok {
		c.Key = key
	} else {
		key, err := expandReferences(c.Key, "key")
		if err != nil {
			return err
		}
		c.Key = key
	}
	if value, ok := valueFor("context_window", "TWILIGHT_AGENT_CONTEXT_WINDOW"); ok {
		window, err := strconv.Atoi(value)
		if err != nil || window <= 0 {
			return errors.New("TWILIGHT_AGENT_CONTEXT_WINDOW or --context-window must be a positive integer")
		}
		c.ContextWindow = window
	}
	if c.TLS.Enabled {
		if endpoint, err := url.Parse(c.RPC); err == nil && endpoint.Scheme == "http" && loopbackHost(endpoint.Hostname()) {
			endpoint.Scheme = "https"
			c.RPC = endpoint.String()
		}
	}
	return nil
}

func expandReferences(value, field string) (string, error) {
	var result strings.Builder
	for {
		before, rest, found := strings.Cut(value, "${")
		result.WriteString(before)
		if !found {
			return result.String(), nil
		}
		name, after, closed := strings.Cut(rest, "}")
		if !closed || name == "" {
			return "", fmt.Errorf("%s contains an invalid environment reference", field)
		}
		replacement, exists := os.LookupEnv(name)
		if !exists {
			return "", fmt.Errorf("%s references unset environment variable %s", field, name)
		}
		result.WriteString(replacement)
		value = after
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
	if c.TLS.Enabled {
		host, _, err := net.SplitHostPort(c.Listen)
		if err != nil {
			return fmt.Errorf("invalid listen address: %w", err)
		}
		if !loopbackHost(host) {
			return errors.New("automatic local TLS requires a loopback listen address")
		}
	}
	seenMCP := make(map[string]struct{}, len(c.MCPServers))
	for _, server := range c.MCPServers {
		if server.Name == "" || server.Command == "" {
			return errors.New("each mcp server requires a name and command")
		}
		if strings.ContainsAny(server.Name, "/\\ \t\n") {
			return fmt.Errorf("invalid mcp server name %q", server.Name)
		}
		if _, exists := seenMCP[server.Name]; exists {
			return fmt.Errorf("duplicate mcp server name %q", server.Name)
		}
		seenMCP[server.Name] = struct{}{}
	}
	if c.TUI.StatusPosition != "top" && c.TUI.StatusPosition != "bottom" {
		return errors.New("tui.status_position must be top or bottom")
	}
	if c.TUI.StartupSession != StartupSessionNew && c.TUI.StartupSession != StartupSessionResumeLatest {
		return errors.New("tui.startup_session must be new or resume_latest")
	}
	if _, err := CanonicalProvider(c.Provider); err != nil {
		return err
	}
	if c.ContextWindow <= 0 {
		return errors.New("context_window must be positive")
	}
	if strings.IndexFunc(c.Key, func(r rune) bool { return unicode.IsSpace(r) || unicode.IsControl(r) }) >= 0 {
		return errors.New("key must be a single value without whitespace or control characters")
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

func loopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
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

func (c Config) environmentKey() (string, bool) {
	for _, name := range []string{c.CredentialEnv(), "TWILIGHT_AGENT_KEY"} {
		if key, ok := os.LookupEnv(name); ok {
			return key, true
		}
	}
	return "", false
}

// APIKey resolves credentials for this provider connection only.
func (c Config) APIKey(configPath string) (string, error) {
	if key, ok := c.environmentKey(); ok {
		return key, nil
	}
	if c.Key != "" {
		return c.Key, nil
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
