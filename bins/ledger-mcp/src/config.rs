use std::io::ErrorKind;
use std::net::IpAddr;
use std::path::{Path, PathBuf};

use adapter_secrets::{ExposeSecret, SecretString};
use serde::Deserialize;
use sqlx::postgres::{PgConnectOptions, PgSslMode};

pub const APP_IDENTIFIER: &str = "id.zenith.ledger";
pub const CONFIG_FILE: &str = "config.json";
pub const CREDENTIAL_SERVICE: &str = "id.zenith.ledger";
pub const PASSWORD_ACCOUNT: &str = "database-password";
pub const DEMO_PASSWORD_ACCOUNT: &str = "demo-database-password";
pub const DEMO_DATABASE: &str = "ledger_demo";
pub const DEMO_ROLE: &str = "ledger_demo_owner";

const MAX_HOST_LEN: usize = 253;
const MAX_NAME_LEN: usize = 63;
const USAGE: &str = "pemakaian: ledger-mcp [--demo] [--read-only] [--config-dir <dir>]";

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct Options {
    pub demo: bool,
    pub read_only: bool,
    pub config_dir: Option<PathBuf>,
}

fn set_once(flag: &mut bool, name: &str) -> Result<(), String> {
    if *flag {
        return Err(format!("{name} disebut lebih dari sekali; {USAGE}"));
    }
    *flag = true;
    Ok(())
}

impl Options {
    pub fn parse(args: impl IntoIterator<Item = String>) -> Result<Self, String> {
        let mut options = Self::default();
        let mut args = args.into_iter();
        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--demo" => set_once(&mut options.demo, "--demo")?,
                "--read-only" => set_once(&mut options.read_only, "--read-only")?,
                "--config-dir" if options.config_dir.is_none() => {
                    let directory = args
                        .next()
                        .filter(|value| !value.is_empty() && !value.starts_with("--"))
                        .ok_or_else(|| format!("--config-dir butuh direktori; {USAGE}"))?;
                    options.config_dir = Some(PathBuf::from(directory));
                }
                _ => return Err(format!("argumen tidak dikenal; {USAGE}")),
            }
        }
        Ok(options)
    }
}

pub fn default_config_dir() -> Result<PathBuf, String> {
    std::env::var_os("APPDATA")
        .filter(|value| !value.is_empty())
        .map(|value| PathBuf::from(value).join(APP_IDENTIFIER))
        .ok_or_else(|| "APPDATA belum diset; pakai --config-dir".to_string())
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct ConnectionSettings {
    pub host: String,
    pub port: u32,
    pub database: String,
    pub user: String,
    #[serde(default)]
    pub allow_remote: bool,
}

impl Default for ConnectionSettings {
    fn default() -> Self {
        Self {
            host: "127.0.0.1".to_string(),
            port: 5432,
            database: "ledger".to_string(),
            user: "ledger_runtime".to_string(),
            allow_remote: false,
        }
    }
}

fn is_loopback(host: &str) -> bool {
    host.eq_ignore_ascii_case("localhost")
        || host
            .trim_start_matches('[')
            .trim_end_matches(']')
            .parse::<IpAddr>()
            .is_ok_and(|address| address.is_loopback())
}

impl ConnectionSettings {
    pub fn load(config_dir: &Path) -> Result<Self, String> {
        match std::fs::read(config_dir.join(CONFIG_FILE)) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map_err(|_| "config.json koneksi tidak sah".to_string()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(Self::default()),
            Err(_) => Err("config.json koneksi tidak dapat dibaca".to_string()),
        }
    }

    pub fn for_demo(&self) -> Self {
        Self {
            database: DEMO_DATABASE.to_string(),
            user: DEMO_ROLE.to_string(),
            ..self.clone()
        }
    }

    pub fn validated_port(&self) -> Result<u16, String> {
        for (field, value, max_len) in [
            ("host", &self.host, MAX_HOST_LEN),
            ("database", &self.database, MAX_NAME_LEN),
            ("user", &self.user, MAX_NAME_LEN),
        ] {
            if value.is_empty()
                || value.len() > max_len
                || value
                    .chars()
                    .any(|character| character.is_control() || character.is_whitespace())
            {
                return Err(format!("{field} pada config.json tidak sah"));
            }
        }
        if !self.allow_remote && !is_loopback(&self.host) {
            return Err("host jarak jauh butuh allow_remote di config.json".to_string());
        }
        u16::try_from(self.port)
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| "port pada config.json harus 1 sampai 65535".to_string())
    }

    pub fn connect_options(&self, password: &SecretString) -> Result<PgConnectOptions, String> {
        let ssl_mode = if is_loopback(&self.host) {
            PgSslMode::Disable
        } else {
            PgSslMode::VerifyFull
        };
        Ok(PgConnectOptions::new_without_pgpass()
            .host(&self.host)
            .port(self.validated_port()?)
            .database(&self.database)
            .username(&self.user)
            .password(password.expose_secret())
            .ssl_mode(ssl_mode))
    }
}
