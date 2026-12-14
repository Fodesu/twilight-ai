use anyhow::{Context, Result, bail};
use clap::{Args, Subcommand};
use serde::{Deserialize, Serialize};
#[cfg(unix)]
use std::os::unix::fs::{DirBuilderExt, OpenOptionsExt};
use std::{
    collections::BTreeMap,
    fs::{self, File, OpenOptions},
    io::{self, IsTerminal, Read, Write},
    path::{Path, PathBuf},
};

#[derive(Clone, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    pub provider: String,
    pub model: String,
    pub base_url: String,
    pub key: String,
    pub rpc: String,
    pub listen: String,
    pub data_dir: String,
    pub workspace: String,
    pub context_window: u64,
    pub tls: TLSConfig,
    pub tui: crate::ui::TuiConfig,
}

#[derive(Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct TLSConfig {
    pub enabled: bool,
}

impl Default for TLSConfig {
    fn default() -> Self {
        Self { enabled: true }
    }
}

impl Default for Config {
    fn default() -> Self {
        Self {
            provider: "openai-responses".into(),
            model: String::new(),
            base_url: String::new(),
            key: String::new(),
            rpc: "http://127.0.0.1:7337".into(),
            listen: "127.0.0.1:7337".into(),
            data_dir: String::new(),
            workspace: ".".into(),
            context_window: 128000,
            tls: TLSConfig::default(),
            tui: crate::ui::TuiConfig::default(),
        }
    }
}

pub fn is_local_endpoint(endpoint: &str) -> bool {
    let Ok(url) = url::Url::parse(endpoint) else {
        return false;
    };
    match url.host() {
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        Some(url::Host::Ipv4(address)) => address.is_loopback(),
        Some(url::Host::Ipv6(address)) => address.is_loopback(),
        _ => false,
    }
}

impl Config {
    pub fn apply_env(&mut self) -> Result<()> {
        self.resolve(None)?;
        self.key = match self.environment_key()? {
            Some((_, key)) => key,
            None => expand_references(&self.key, "key")?,
        };
        anyhow::ensure!(
            !self
                .key
                .chars()
                .any(|c| c.is_whitespace() || c.is_control()),
            "key must be a single value without whitespace or control characters"
        );
        Ok(())
    }

    pub fn resolve(&mut self, rpc_override: Option<String>) -> Result<()> {
        if let Ok(value) = std::env::var("TWILIGHT_AGENT_HOME") {
            self.data_dir = value;
        }
        for (field, target) in [
            ("provider", &mut self.provider),
            ("model", &mut self.model),
            ("base_url", &mut self.base_url),
            ("rpc", &mut self.rpc),
            ("listen", &mut self.listen),
            ("data_dir", &mut self.data_dir),
            ("workspace", &mut self.workspace),
        ] {
            let name = format!("TWILIGHT_AGENT_{}", field.to_uppercase());
            if let Ok(value) = std::env::var(&name) {
                *target = value;
            }
            if field == "rpc"
                && let Some(value) = &rpc_override
            {
                *target = value.clone();
            }
            *target = expand_references(target, field)?;
        }
        if let Ok(value) = std::env::var("TWILIGHT_AGENT_CONTEXT_WINDOW") {
            self.context_window = value
                .parse::<u64>()
                .ok()
                .filter(|window| *window > 0 && *window <= i64::MAX as u64)
                .context("TWILIGHT_AGENT_CONTEXT_WINDOW must be a positive integer")?;
        }
        if self.tls.enabled && is_local_endpoint(&self.rpc) {
            let mut endpoint = url::Url::parse(&self.rpc)?;
            if endpoint.scheme() == "http" {
                endpoint
                    .set_scheme("https")
                    .map_err(|_| anyhow::anyhow!("could not enable local TLS"))?;
                self.rpc = endpoint.into();
            }
        }
        Ok(())
    }

    pub fn validate(&self) -> Result<()> {
        canonical_provider(&self.provider)?;
        anyhow::ensure!(self.context_window > 0, "context_window must be positive");
        for (name, value) in [("base_url", &self.base_url), ("rpc", &self.rpc)] {
            if name == "base_url" && value.is_empty() {
                continue;
            }
            let url = url::Url::parse(value).with_context(|| format!("invalid {name}"))?;
            anyhow::ensure!(
                matches!(url.scheme(), "http" | "https")
                    && url.host_str().is_some()
                    && url.username().is_empty()
                    && url.password().is_none()
                    && url.query().is_none()
                    && url.fragment().is_none(),
                "{name} must be an HTTP(S) URL without credentials, query, or fragment"
            );
        }
        Ok(())
    }

    fn credential_id(&self) -> Result<String> {
        let provider = canonical_provider(&self.provider)?;
        let base = self.base_url.trim_end_matches('/');
        let base = if base.is_empty() {
            match provider {
                "anthropic" => "https://api.anthropic.com/v1",
                _ => "https://api.openai.com/v1",
            }
        } else {
            base
        };
        Ok(format!("{provider}|{base}"))
    }

    fn credential_env(&self) -> &'static str {
        match self.provider.as_str() {
            "anthropic" => "ANTHROPIC_API_KEY",
            _ => "OPENAI_API_KEY",
        }
    }

    fn environment_key(&self) -> Result<Option<(&'static str, String)>> {
        for name in [self.credential_env(), "TWILIGHT_AGENT_KEY"] {
            if let Some(value) = std::env::var_os(name) {
                let key = value
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("{name} must contain UTF-8 text"))?;
                return Ok(Some((name, key)));
            }
        }
        Ok(None)
    }
}

fn expand_references(mut value: &str, field: &str) -> Result<String> {
    let mut result = String::new();
    while let Some((before, rest)) = value.split_once("${") {
        result.push_str(before);
        let (name, after) = rest
            .split_once('}')
            .filter(|(name, _)| !name.is_empty())
            .with_context(|| format!("{field} contains an invalid environment reference"))?;
        let replacement = std::env::var(name).map_err(|_| {
            anyhow::anyhow!("{field} references unavailable environment variable {name}")
        })?;
        result.push_str(&replacement);
        value = after;
    }
    result.push_str(value);
    Ok(result)
}

fn canonical_provider(provider: &str) -> Result<&str> {
    match provider {
        "" | "openai" | "openai-responses" => Ok("openai-responses"),
        "openai-completions" | "anthropic" => Ok(provider),
        _ => bail!("unsupported provider {provider:?}"),
    }
}

#[derive(Args)]
pub struct Login {
    /// Provider to save, defaults to environment or configuration.
    #[arg(long)]
    provider: Option<String>,
    /// Default model ID to save.
    #[arg(long)]
    model: Option<String>,
    /// Provider API base URL. An empty value restores the provider default.
    #[arg(long)]
    base_url: Option<String>,
    /// Read the API key from stdin for scripts and secret managers.
    #[arg(long)]
    api_key_stdin: bool,
    /// Show credential source for the active provider connection.
    #[arg(long, conflicts_with_all = ["provider", "model", "base_url", "api_key_stdin"])]
    status: bool,
}

#[derive(Subcommand)]
pub enum ConfigCommand {
    /// Create a default configuration without overwriting an existing file.
    Init,
    /// Print effective non-secret settings, including environment overrides.
    Show,
    /// Print the configuration file path.
    Path,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Credentials {
    credentials: BTreeMap<String, String>,
}

pub struct ConfigFile {
    path: PathBuf,
    explicit: bool,
}

pub fn default_directory() -> Result<PathBuf> {
    let root = std::env::var_os("XDG_CONFIG_HOME")
        .filter(|value| !value.is_empty())
        .map(PathBuf::from)
        .or_else(|| std::env::var_os("HOME").map(|home| PathBuf::from(home).join(".config")))
        .context("could not find the user configuration directory")?;
    Ok(root.join("twilight"))
}

impl ConfigFile {
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn is_explicit(&self) -> bool {
        self.explicit
    }

    pub fn save_tui_setting(&self, key: &str, value: serde_json::Value) -> Result<()> {
        let _lock = self.lock()?;
        let mut config = self.load(true)?;
        let mut tui = serde_json::to_value(config.tui)?;
        tui[key] = value;
        config.tui = serde_json::from_value(tui)?;
        atomic_json(&self.path, &config)
    }

    pub fn new(path: Option<PathBuf>) -> Result<Self> {
        let explicit = path.is_some();
        let path = match path {
            Some(path) => path,
            None => default_directory()?.join("config.json"),
        };
        // Resolve once so lock, credential, and config paths use the same directory.
        let path = std::path::absolute(path)?;
        anyhow::ensure!(
            !matches!(
                path.file_name().and_then(|v| v.to_str()),
                Some("credentials.json" | ".config.lock")
            ),
            "the config path collides with a credential storage file"
        );
        Ok(Self { path, explicit })
    }

    pub fn load(&self, allow_create: bool) -> Result<Config> {
        let config: Config = match fs::read(&self.path) {
            Ok(bytes) => serde_json::from_slice(&bytes).map_err(|error| {
                let problem = if error.is_data() {
                    "invalid configuration field or type"
                } else {
                    "invalid JSON"
                };
                anyhow::anyhow!(
                    "{problem} in {} at line {}, column {}",
                    self.path.display(),
                    error.line(),
                    error.column()
                )
            })?,
            Err(e) if e.kind() == io::ErrorKind::NotFound && (allow_create || !self.explicit) => {
                Config::default()
            }
            Err(e) => return Err(e).with_context(|| format!("read {}", self.path.display())),
        };
        Ok(config)
    }

    fn credentials_path(&self) -> PathBuf {
        self.path.with_file_name("credentials.json")
    }

    fn credentials(&self) -> Result<Credentials> {
        let path = self.credentials_path();
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|_| anyhow::anyhow!("invalid credentials file {}", path.display())),
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(Credentials::default()),
            Err(e) => Err(e).with_context(|| format!("read {}", path.display())),
        }
    }

    fn lock(&self) -> Result<File> {
        let parent = self.path.parent().context("configuration has no parent")?;
        let mut builder = fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        builder.mode(0o700);
        builder.create(parent)?;
        let lock = private_options()
            .create(true)
            .truncate(false)
            .read(true)
            .open(parent.join(".config.lock"))?;
        lock.lock()?;
        Ok(lock)
    }

    pub fn command(&self, command: ConfigCommand) -> Result<()> {
        match command {
            ConfigCommand::Path => println!("{}", self.path.display()),
            ConfigCommand::Init => {
                let _lock = self.lock()?;
                anyhow::ensure!(!self.path.exists(), "configuration already exists");
                atomic_json(&self.path, &Config::default())?;
                println!("Created {}", self.path.display());
            }
            ConfigCommand::Show => {
                let mut config = self.load(false)?;
                config.apply_env()?;
                config.validate()?;
                if !config.key.is_empty() {
                    config.key = "[redacted]".into();
                }
                println!("{}", serde_json::to_string_pretty(&config)?);
            }
        }
        Ok(())
    }

    pub fn login(&self, args: Login) -> Result<()> {
        if args.status {
            let mut config = self.load(false)?;
            config.apply_env()?;
            config.validate()?;
            let source = if let Some((name, key)) = config.environment_key()? {
                anyhow::ensure!(!key.is_empty(), "{name} is empty");
                name.to_owned()
            } else if !config.key.is_empty() {
                format!("{} (key)", self.path.display())
            } else if self
                .credentials()?
                .credentials
                .contains_key(&config.credential_id()?)
            {
                self.credentials_path().display().to_string()
            } else {
                bail!("no API key saved for {}", config.credential_id()?);
            };
            println!(
                "Provider {}\nCredential source {source}",
                config.credential_id()?
            );
            return Ok(());
        }

        // Read secrets before taking the writer lock, so an interactive prompt
        // does not block another terminal's configuration commands.
        let mut key = if args.api_key_stdin {
            let mut key = String::new();
            io::stdin().take(64 * 1024 + 1).read_to_string(&mut key)?;
            anyhow::ensure!(key.len() <= 64 * 1024, "API key exceeds 64 KiB");
            key
        } else {
            anyhow::ensure!(
                io::stdin().is_terminal(),
                "use --api-key-stdin when input is redirected"
            );
            rpassword::prompt_password("API key (hidden) ")?
        };
        key = key.trim().to_owned();
        anyhow::ensure!(
            !key.is_empty()
                && !key.chars().any(char::is_whitespace)
                && !key.chars().any(char::is_control),
            "API key must be a nonempty single value"
        );

        let _lock = self.lock()?;
        let mut saved = self.load(true)?;
        let mut effective = saved.clone();
        effective.apply_env()?;
        saved.provider = args.provider.unwrap_or(effective.provider.clone());
        saved.provider = canonical_provider(&saved.provider)?.to_owned();
        let changed_provider = saved.provider != canonical_provider(&effective.provider)?;
        if changed_provider {
            effective.model.clear();
            effective.base_url.clear();
        }
        saved.model = args.model.unwrap_or(effective.model);
        saved.base_url = args.base_url.unwrap_or(effective.base_url);
        let mut validation = saved.clone();
        validation.rpc = effective.rpc;
        validation.context_window = effective.context_window;
        validation.key = effective.key;
        validation.validate()?;
        let mut credentials = self.credentials()?;
        credentials.credentials.insert(saved.credential_id()?, key);
        // Publish the credential first. Every newly selected connection already
        // has its key if the process stops between these two atomic writes.
        atomic_json(&self.credentials_path(), &credentials)?;
        atomic_json(&self.path, &saved)?;
        println!("Saved API key for {}", saved.credential_id()?);
        println!("Configuration {}", self.path.display());
        if saved.model.is_empty() {
            println!("Set model in the configuration before running a prompt.");
        }
        println!("Start or restart agentd to load these settings.");
        Ok(())
    }

    pub fn logout(&self) -> Result<()> {
        let _lock = self.lock()?;
        let mut config = self.load(false)?;
        config.apply_env()?;
        config.validate()?;
        let mut credentials = self.credentials()?;
        credentials.credentials.remove(&config.credential_id()?);
        atomic_json(&self.credentials_path(), &credentials)?;
        println!("Removed saved API key for {}", config.credential_id()?);
        if let Some((name, _)) = config.environment_key()? {
            println!("Credential source {name}");
        } else if !config.key.is_empty() {
            println!("Credential source {} (key)", self.path.display());
        }
        println!("Restart agentd to reload credentials.");
        Ok(())
    }
}

fn private_options() -> OpenOptions {
    let mut options = OpenOptions::new();
    options.write(true);
    #[cfg(unix)]
    options.mode(0o600);
    options
}

fn atomic_json(path: &Path, value: &impl Serialize) -> Result<()> {
    let parent = path.parent().context("configuration has no parent")?;
    let temp = parent.join(format!(".{}.tmp", crate::input_id()));
    let result = (|| -> Result<()> {
        let mut file = private_options().create_new(true).open(&temp)?;
        serde_json::to_writer_pretty(&mut file, value)?;
        file.write_all(b"\n")?;
        file.sync_all()?;
        fs::rename(&temp, path)?;
        File::open(parent)?.sync_all()?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temp);
    }
    result.with_context(|| format!("save {}", path.display()))
}
