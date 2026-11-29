use anyhow::{anyhow, Result};
use std::fs;
use std::path::PathBuf;
use std::sync::OnceLock;

// aw-notify собирается отдельно от aw-server-rust. Контракт совпадает с aw-models::paths.
fn absolute(value: PathBuf, key: &str) -> PathBuf {
    assert!(value.is_absolute(), "{key}: expected an absolute path");
    value
}

fn env_path(key: &str) -> Option<PathBuf> {
    std::env::var_os(key).map(|value| absolute(value.into(), key))
}

fn table_path(table: &toml::Table, key: &str) -> Option<PathBuf> {
    table.get(key).map(|value| {
        absolute(
            PathBuf::from(value.as_str().expect("Expected a path string")),
            key,
        )
    })
}

fn settings() -> &'static toml::Table {
    static SETTINGS: OnceLock<toml::Table> = OnceLock::new();
    SETTINGS.get_or_init(|| {
        let explicit = env_path("AW_PATHS_FILE");
        let path = explicit.clone().or_else(|| {
            let root = if cfg!(windows) {
                ::dirs::data_local_dir()
            } else {
                ::dirs::config_dir()
            }?;
            Some(root.join("activitywatch").join("paths.toml"))
        });
        let Some(path) = path else {
            return toml::Table::new();
        };
        let content = match fs::read_to_string(&path) {
            Ok(content) => content,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound && explicit.is_none() => {
                return toml::Table::new()
            }
            Err(e) => panic!(
                "Unable to read storage configuration {}: {e}",
                path.display()
            ),
        };
        let mut parsed: toml::Table = content
            .parse()
            .unwrap_or_else(|_| panic!("Invalid storage configuration: {}", path.display()));
        let Some(paths) = parsed.remove("paths") else {
            return toml::Table::new();
        };
        let paths = paths.as_table().expect("[paths] must be a table").clone();
        for key in paths.keys() {
            assert!(
                ["root", "data", "config", "logs", "cache"].contains(&key.as_str()),
                "Unknown storage category"
            );
            let _ = table_path(&paths, key);
        }
        paths
    })
}

fn configured_root(kind: &str, env: &str) -> Option<PathBuf> {
    let table = settings();
    let mut root = env_path(env)
        .or_else(|| env_path("AW_HOME").map(|root| root.join(kind)))
        .or_else(|| table_path(table, kind))
        .or_else(|| table_path(table, "root").map(|root| root.join(kind)))?;
    if let Ok(profile) = std::env::var("AW_PROFILE") {
        if !profile.is_empty() && profile != "default" {
            assert!(
                profile.len() <= 32
                    && profile.as_bytes()[0].is_ascii_alphanumeric()
                    && profile.bytes().all(|b| b.is_ascii_lowercase()
                        || b.is_ascii_digit()
                        || b == b'-'
                        || b == b'_'),
                "Invalid ActivityWatch profile"
            );
            root = root.join("profiles").join(profile);
        }
    }
    Some(root.join("aw-notify"))
}

/// Get the default configuration path following ActivityWatch conventions
pub fn get_default_config_path() -> PathBuf {
    if let Some(root) = configured_root("config", "AW_CONFIG_DIR") {
        return root.join("config.toml");
    }
    let mut path = ::dirs::config_dir().unwrap_or_else(|| PathBuf::from("."));
    path.push("activitywatch");
    path.push("aw-notify");
    path.push("config.toml");
    path
}

/// Get the log directory path following ActivityWatch conventions
pub fn get_log_dir() -> Result<PathBuf> {
    if let Some(root) = configured_root("logs", "AW_LOG_DIR") {
        fs::create_dir_all(&root)?;
        return Ok(root);
    }
    #[cfg(target_os = "linux")]
    {
        let mut dir = ::dirs::cache_dir().ok_or_else(|| anyhow!("Failed to get cache dir"))?;
        dir.push("activitywatch");
        dir.push("aw-notify");
        dir.push("log");
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    #[cfg(target_os = "windows")]
    {
        let mut dir =
            ::dirs::data_local_dir().ok_or_else(|| anyhow!("Failed to get local data dir"))?;
        dir.push("activitywatch");
        dir.push("Logs");
        dir.push("aw-notify");
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        // macOS and other Unix-like systems
        let mut dir = ::dirs::home_dir().ok_or_else(|| anyhow!("Failed to get home dir"))?;
        dir.push("Library");
        dir.push("Logs");
        dir.push("activitywatch");
        dir.push("aw-notify");
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }
}

/// Get the state directory for the lease file following ActivityWatch conventions.
/// Uses `~/.local/state/activitywatch/aw-notify/` on Linux, the data-local dir on
/// Windows, and `~/Library/Application Support/...` on macOS.
pub fn get_state_dir() -> Result<PathBuf> {
    if let Some(root) = configured_root("data", "AW_DATA_DIR") {
        fs::create_dir_all(&root)?;
        return Ok(root);
    }
    #[cfg(target_os = "linux")]
    {
        let mut dir = ::dirs::state_dir()
            .or_else(|| {
                // Fall back to ~/.local/state if the dirs crate can't resolve it
                ::dirs::home_dir().map(|h| h.join(".local").join("state"))
            })
            .ok_or_else(|| anyhow!("Failed to get state dir"))?;
        dir.push("activitywatch");
        dir.push("aw-notify");
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    #[cfg(target_os = "windows")]
    {
        let mut dir =
            ::dirs::data_local_dir().ok_or_else(|| anyhow!("Failed to get local data dir"))?;
        dir.push("activitywatch");
        dir.push("aw-notify");
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }

    #[cfg(not(any(target_os = "linux", target_os = "windows")))]
    {
        // macOS and other Unix-like systems
        let mut dir = ::dirs::home_dir().ok_or_else(|| anyhow!("Failed to get home dir"))?;
        dir.push("Library");
        dir.push("Application Support");
        dir.push("activitywatch");
        dir.push("aw-notify");
        fs::create_dir_all(&dir)?;
        Ok(dir)
    }
}
