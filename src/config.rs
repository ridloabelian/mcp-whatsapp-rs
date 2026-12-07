use anyhow::{Context, Result, bail};
use std::collections::HashSet;
use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::{Path, PathBuf};

/// Exit code emitted when `daemon` starts without an existing paired WhatsApp session.
/// Matched in `RestartPreventExitStatus=2` so systemd does not spin in a restart loop.
pub const EXIT_CODE_UNPAIRED: i32 = 2;

/// Runtime configuration shared across `pair`, `daemon`, `mcp`, `status`, and `recap`.
#[derive(Debug, Clone)]
pub struct AppConfig {
    pub data_dir: PathBuf,
    pub chat_filter: ChatFilter,
    pub include_status: bool,
    pub include_newsletters: bool,
}

impl AppConfig {
    /// Load configuration from CLI overrides and environment variables.
    pub fn load(
        data_dir_override: Option<&Path>,
        include_status: bool,
        include_newsletters: bool,
    ) -> Result<Self> {
        let data_dir = resolve_data_dir(data_dir_override)?;
        let allowlist = parse_env_list("MCP_WHATSAPP_CHAT_ALLOWLIST");
        let denylist = parse_env_list("MCP_WHATSAPP_CHAT_DENYLIST");
        let include_status = include_status || env_flag("MCP_WHATSAPP_INCLUDE_STATUS");
        let include_newsletters =
            include_newsletters || env_flag("MCP_WHATSAPP_INCLUDE_NEWSLETTERS");

        Ok(Self {
            data_dir,
            chat_filter: ChatFilter::new(allowlist, denylist),
            include_status,
            include_newsletters,
        })
    }

    pub fn session_db_path(&self) -> PathBuf {
        self.data_dir.join("session.db")
    }

    pub fn archive_db_path(&self) -> PathBuf {
        self.data_dir.join("archive.db")
    }

    pub fn lock_file_path(&self) -> PathBuf {
        self.data_dir.join("daemon.lock")
    }
}

/// Filters visible chats based on optional allowlist and denylist sets.
#[derive(Debug, Clone, Default)]
pub struct ChatFilter {
    allowlist: HashSet<String>,
    denylist: HashSet<String>,
}

impl ChatFilter {
    pub fn new(
        allowlist: impl IntoIterator<Item = String>,
        denylist: impl IntoIterator<Item = String>,
    ) -> Self {
        Self {
            allowlist: allowlist
                .into_iter()
                .map(|s| canonical_filter_key(&s))
                .filter(|s| !s.is_empty())
                .collect(),
            denylist: denylist
                .into_iter()
                .map(|s| canonical_filter_key(&s))
                .filter(|s| !s.is_empty())
                .collect(),
        }
    }

    /// Returns true if the chat JID is permitted by both allowlist and denylist.
    pub fn is_allowed(&self, chat_jid: &str) -> bool {
        let canonical = canonical_filter_key(chat_jid);
        let user_only = jid_user_part(chat_jid);

        if self.denylist.contains(&canonical) || self.denylist.contains(user_only) {
            return false;
        }
        if self.allowlist.is_empty() {
            return true;
        }
        self.allowlist.contains(&canonical) || self.allowlist.contains(user_only)
    }
}

/// Normalize phone numbers and JIDs into a canonical filter key.
/// - `+62 812-345` -> `62812345`
/// - `62812345:12@s.whatsapp.net` -> `62812345`
/// - `1203630001@g.us` -> `1203630001@g.us`
/// - `998877:1@lid` -> `998877@lid`
pub fn canonical_filter_key(raw: &str) -> String {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        return String::new();
    }
    if let Some((user_and_dev, domain)) = trimmed.split_once('@') {
        let user = user_and_dev.split(':').next().unwrap_or(user_and_dev);
        if domain == "s.whatsapp.net" || domain == "c.us" {
            return user.trim_start_matches('+').to_string();
        }
        return format!("{user}@{domain}");
    }
    let stripped = trimmed.trim_start_matches('+');
    if stripped
        .chars()
        .all(|c| c.is_ascii_digit() || c == ' ' || c == '-')
    {
        return stripped.chars().filter(|c| c.is_ascii_digit()).collect();
    }
    stripped.to_string()
}

/// Extract bare user part (before `:` and `@`) from a JID string.
pub fn jid_user_part(jid: &str) -> &str {
    let before_at = jid.split('@').next().unwrap_or(jid);
    before_at.split(':').next().unwrap_or(before_at)
}

/// Resolve private data directory in precedence:
/// CLI `--data-dir` > `MCP_WHATSAPP_DATA_DIR` > `$XDG_DATA_HOME/mcp-whatsapp-rs` > `$HOME/.local/share/mcp-whatsapp-rs`.
pub fn resolve_data_dir(cli_override: Option<&Path>) -> Result<PathBuf> {
    if let Some(dir) = cli_override {
        return Ok(dir.to_path_buf());
    }
    if let Ok(env_dir) = std::env::var("MCP_WHATSAPP_DATA_DIR") {
        let trimmed = env_dir.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    if let Ok(xdg) = std::env::var("XDG_DATA_HOME") {
        let trimmed = xdg.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed).join("mcp-whatsapp-rs"));
        }
    }
    let home = std::env::var("HOME").context("Neither XDG_DATA_HOME nor HOME is set")?;
    Ok(PathBuf::from(home)
        .join(".local")
        .join("share")
        .join("mcp-whatsapp-rs"))
}

/// Create directory if missing and enforce `0700` permissions on Unix.
pub fn ensure_private_dir(path: &Path) -> Result<()> {
    if !path.exists() {
        std::fs::create_dir_all(path)
            .with_context(|| format!("Failed to create private directory {}", path.display()))?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .with_context(|| format!("Failed to chmod 0700 on {}", path.display()))?;
    }
    Ok(())
}

/// Restrict file permissions to `0600` on Unix if the file exists.
pub fn harden_file_perms(path: &Path) -> Result<()> {
    if !path.exists() {
        return Ok(());
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("Failed to chmod 0600 on {}", path.display()))?;
    }
    Ok(())
}

/// Harden session/archive DB files and their SQLite WAL/SHM sidecars to `0600`.
pub fn harden_sqlite_files(db_path: &Path) {
    let _ = harden_file_perms(db_path);
    if let Some(s) = db_path.to_str() {
        let _ = harden_file_perms(Path::new(&format!("{s}-wal")));
        let _ = harden_file_perms(Path::new(&format!("{s}-shm")));
    }
}

/// Exclusive advisory file lock ensuring only one collector (`pair` or `daemon`) owns `session.db`.
#[derive(Debug)]
pub struct CollectorLock {
    _file: File,
}

impl CollectorLock {
    pub fn acquire(lock_path: &Path) -> Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .truncate(false)
            .open(lock_path)
            .with_context(|| format!("Failed to open collector lock {}", lock_path.display()))?;
        harden_file_perms(lock_path)?;

        match file.try_lock() {
            Ok(()) => {
                let _ = file.set_len(0);
                let _ = writeln!(file, "{}", std::process::id());
                let _ = file.flush();
                Ok(Self { _file: file })
            }
            Err(std::fs::TryLockError::WouldBlock) => {
                let owner_pid = std::fs::read_to_string(lock_path).unwrap_or_default();
                let pid_note = if owner_pid.trim().is_empty() {
                    String::new()
                } else {
                    format!(" (held by PID {})", owner_pid.trim())
                };
                bail!(
                    "Another mcp-whatsapp-rs collector (pair or daemon) already holds {}{}. Stop the running collector before starting another.",
                    lock_path.display(),
                    pid_note
                );
            }
            Err(std::fs::TryLockError::Error(e)) => Err(e)
                .with_context(|| format!("Failed to acquire file lock on {}", lock_path.display())),
        }
    }
}

fn parse_env_list(var: &str) -> Vec<String> {
    std::env::var(var)
        .unwrap_or_default()
        .split([',', ';', '\n'])
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .collect()
}

fn env_flag(var: &str) -> bool {
    matches!(
        std::env::var(var)
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase()
            .as_str(),
        "1" | "true" | "yes" | "on"
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn canonical_filter_normalizes_phones_and_jids() {
        assert_eq!(canonical_filter_key("+62 812-3456-789"), "628123456789");
        assert_eq!(
            canonical_filter_key("628123456789:14@s.whatsapp.net"),
            "628123456789"
        );
        assert_eq!(
            canonical_filter_key("120363000111222@g.us"),
            "120363000111222@g.us"
        );
        assert_eq!(canonical_filter_key("998877:2@lid"), "998877@lid");
    }

    #[test]
    fn chat_filter_honors_allowlist_and_denylist() {
        let filter = ChatFilter::new(
            vec!["+628123456789".to_string(), "1203630001@g.us".to_string()],
            vec!["628123456789@s.whatsapp.net".to_string()],
        );
        // Denylist wins over allowlist.
        assert!(!filter.is_allowed("628123456789@s.whatsapp.net"));
        assert!(filter.is_allowed("1203630001@g.us"));
        assert!(!filter.is_allowed("6289999999@s.whatsapp.net"));
    }

    #[test]
    fn collector_lock_blocks_concurrent_second_holder() {
        let dir = TempDir::new().unwrap();
        let lock_path = dir.path().join("daemon.lock");
        let first = CollectorLock::acquire(&lock_path).expect("first lock succeeds");
        let second = CollectorLock::acquire(&lock_path);
        assert!(second.is_err(), "second lock must fail while first is held");
        drop(first);
        CollectorLock::acquire(&lock_path).expect("lock succeeds after first is dropped");
    }

    #[cfg(unix)]
    #[test]
    fn private_dir_and_file_permissions_are_strict() {
        use std::os::unix::fs::PermissionsExt;
        let dir = TempDir::new().unwrap();
        let sub = dir.path().join("wa-private");
        ensure_private_dir(&sub).unwrap();
        let mode = std::fs::metadata(&sub).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700);

        let f = sub.join("archive.db");
        std::fs::write(&f, b"test").unwrap();
        harden_file_perms(&f).unwrap();
        let fmode = std::fs::metadata(&f).unwrap().permissions().mode() & 0o777;
        assert_eq!(fmode, 0o600);
    }
}
