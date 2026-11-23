//! Uplink's configuration: `uplink.toml` in the configuration directory, every field optional.

use std::fs;
use std::path::{Path, PathBuf};

use serde::Deserialize;

use crate::Failure;

pub const DEFAULT_LISTEN: &str = "127.0.0.1:7575";

#[derive(Clone, Debug, Deserialize, PartialEq, Eq)]
#[serde(default, deny_unknown_fields)]
pub struct Config {
    /// The `flare` executable: a path, or a name found on `PATH`.
    pub flare: PathBuf,
    /// The Orbit cluster to show; absent leaves the choice to `flare orbit`.
    pub cluster: Option<String>,
    /// Address and port the API listens on.
    pub listen: String,
    /// Host shown in served model URLs in place of the node name Orbit reports.
    pub public_host: Option<String>,
    /// A command, as its words, run before every start: after the previous group stopped and
    /// before `flare orbit run`. It gets `CHALDEA_GROUP` and `CHALDEA_NODES` (the group's
    /// nodes, separated by spaces) in its environment. Empty runs nothing.
    pub pre_start: Vec<String>,
    /// Seconds `pre_start` may take.
    pub pre_start_timeout_seconds: u64,
    /// Seconds a started group may take until rank zero serves.
    pub start_timeout_seconds: u64,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            flare: PathBuf::from("flare"),
            cluster: None,
            listen: DEFAULT_LISTEN.to_owned(),
            public_host: None,
            pre_start: Vec::new(),
            pre_start_timeout_seconds: 120,
            start_timeout_seconds: 1800,
        }
    }
}

fn home() -> PathBuf {
    std::env::var_os("HOME").map_or_else(|| PathBuf::from("."), PathBuf::from)
}

/// `~/.config/chaldea`.
pub fn default_directory() -> PathBuf {
    home().join(".config/chaldea")
}

/// `~/.local/state/chaldea`: the pid file and the log of a detached server.
pub fn state_directory() -> PathBuf {
    home().join(".local/state/chaldea")
}

impl Config {
    /// Read `uplink.toml` from `directory`; a missing file is the defaults.
    pub fn load(directory: &Path) -> Result<Self, Failure> {
        let path = directory.join("uplink.toml");
        match fs::read_to_string(&path) {
            Ok(text) => {
                toml::from_str(&text).map_err(|error| format!("{}: {error}", path.display()).into())
            }
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(Self::default()),
            Err(error) => Err(format!("{}: {error}", path.display()).into()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_missing_file_gives_defaults_and_unknown_fields_are_rejected() {
        let directory = std::env::temp_dir().join(format!("chaldea-config-{}", std::process::id()));
        let _ = fs::remove_dir_all(&directory);
        fs::create_dir_all(&directory).unwrap();
        assert_eq!(Config::load(&directory).unwrap(), Config::default());
        fs::write(
            directory.join("uplink.toml"),
            "flare = \"/opt/flare\"\ncluster = \"sparks\"\npublic_host = \"10.0.20.11\"\n\
             pre_start = [\"/usr/local/bin/purge-all\", \"--quiet\"]\n",
        )
        .unwrap();
        let config = Config::load(&directory).unwrap();
        assert_eq!(config.flare, PathBuf::from("/opt/flare"));
        assert_eq!(config.cluster.as_deref(), Some("sparks"));
        assert_eq!(config.listen, DEFAULT_LISTEN);
        assert_eq!(config.public_host.as_deref(), Some("10.0.20.11"));
        assert_eq!(config.pre_start, ["/usr/local/bin/purge-all", "--quiet"]);
        assert_eq!(config.start_timeout_seconds, 1800);
        fs::write(directory.join("uplink.toml"), "lisen = \"0.0.0.0:1\"\n").unwrap();
        assert!(Config::load(&directory).is_err());
        let _ = fs::remove_dir_all(&directory);
    }
}
