use crate::config::{ChatFilter, harden_sqlite_files, jid_user_part};
use crate::extract::{
    ChatMetaUpdate, NormalizedMessage, matches_owner_identity, normalize_jid_string,
};
use crate::fencing::{DEFAULT_MAX_BODY_CHARS, SNIPPET_MAX_CHARS, fence_optional, fence_untrusted};
use anyhow::{Context, Result};
use rusqlite::{Connection, OpenFlags, OptionalExtension, params, types::Value};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::path::Path;
use std::time::Duration;

const SCHEMA_SQL: &str = r#"
CREATE TABLE IF NOT EXISTS sync_state (
    key TEXT PRIMARY KEY,
    value TEXT NOT NULL,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS contacts (
    jid TEXT PRIMARY KEY,
    lid TEXT,
    phone TEXT,
    push_name TEXT,
    full_name TEXT,
    business_name TEXT,
    updated_at INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS chats (
    jid TEXT PRIMARY KEY,
    name TEXT,
    is_group INTEGER NOT NULL DEFAULT 0,
    is_archived INTEGER NOT NULL DEFAULT 0,
    is_muted_until INTEGER NOT NULL DEFAULT 0,
    is_pinned INTEGER NOT NULL DEFAULT 0,
    marked_unread INTEGER NOT NULL DEFAULT 0,
    unread_count INTEGER NOT NULL DEFAULT 0,
    last_message_ts INTEGER NOT NULL DEFAULT 0,
    last_from_me_ts INTEGER NOT NULL DEFAULT 0,
    last_from_other_ts INTEGER NOT NULL DEFAULT 0,
    last_read_ts INTEGER NOT NULL DEFAULT 0,
    updated_at INTEGER NOT NULL DEFAULT 0
);

CREATE TABLE IF NOT EXISTS messages (
    rowid INTEGER PRIMARY KEY AUTOINCREMENT,
    id TEXT NOT NULL,
    chat_jid TEXT NOT NULL,
    sender_jid TEXT NOT NULL,
    sender_name TEXT,
    is_from_me INTEGER NOT NULL DEFAULT 0,
    is_group INTEGER NOT NULL DEFAULT 0,
    timestamp INTEGER NOT NULL,
    msg_type TEXT NOT NULL,
    body TEXT NOT NULL,
    media_mime TEXT,
    media_filename TEXT,
    quoted_msg_id TEXT,
    quoted_sender TEXT,
    quoted_snippet TEXT,
    mentions_json TEXT NOT NULL DEFAULT '[]',
    is_forwarded INTEGER NOT NULL DEFAULT 0,
    is_edited INTEGER NOT NULL DEFAULT 0,
    is_revoked INTEGER NOT NULL DEFAULT 0,
    UNIQUE(chat_jid, id)
);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    body,
    sender_name,
    chat_jid UNINDEXED,
    content='messages',
    content_rowid='rowid',
    tokenize='unicode61 remove_diacritics 2'
);

CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, body, sender_name, chat_jid)
    VALUES (new.rowid, new.body, coalesce(new.sender_name, ''), new.chat_jid);
END;

CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, body, sender_name, chat_jid)
    VALUES ('delete', old.rowid, old.body, coalesce(old.sender_name, ''), old.chat_jid);
END;

CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE OF body, sender_name, chat_jid ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, body, sender_name, chat_jid)
    VALUES ('delete', old.rowid, old.body, coalesce(old.sender_name, ''), old.chat_jid);
    INSERT INTO messages_fts(rowid, body, sender_name, chat_jid)
    VALUES (new.rowid, new.body, coalesce(new.sender_name, ''), new.chat_jid);
END;

CREATE INDEX IF NOT EXISTS idx_messages_chat_ts ON messages(chat_jid, timestamp DESC, rowid DESC);
CREATE INDEX IF NOT EXISTS idx_messages_ts ON messages(timestamp DESC, rowid DESC);
CREATE INDEX IF NOT EXISTS idx_messages_sender_ts ON messages(sender_jid, timestamp DESC);
CREATE INDEX IF NOT EXISTS idx_chats_last_ts ON chats(last_message_ts DESC);
CREATE INDEX IF NOT EXISTS idx_contacts_lid ON contacts(lid);
CREATE INDEX IF NOT EXISTS idx_contacts_phone ON contacts(phone);
"#;

/// Writer handle to `archive.db` owned exclusively by the collector (`pair` / `daemon`).
pub struct ArchiveWriter {
    conn: Connection,
    db_path: std::path::PathBuf,
}

impl ArchiveWriter {
    pub fn open(path: &Path) -> Result<Self> {
        let conn = Connection::open(path)
            .with_context(|| format!("Failed to open archive DB at {}", path.display()))?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch(
            "PRAGMA journal_mode = WAL;
             PRAGMA synchronous = NORMAL;
             PRAGMA foreign_keys = ON;",
        )?;
        conn.execute_batch(SCHEMA_SQL)?;
        harden_sqlite_files(path);
        Ok(Self {
            conn,
            db_path: path.to_path_buf(),
        })
    }

    pub fn set_sync_state(&self, key: &str, value: &str) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        self.conn.execute(
            "INSERT INTO sync_state (key, value, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(key) DO UPDATE SET value = excluded.value, updated_at = excluded.updated_at",
            params![key, value, now],
        )?;
        Ok(())
    }

    pub fn upsert_messages_batch(&mut self, msgs: &[NormalizedMessage]) -> Result<usize> {
        if msgs.is_empty() {
            return Ok(0);
        }
        let tx = self.conn.transaction()?;
        let mut inserted = 0usize;
        for msg in msgs {
            if insert_message_in_tx(&tx, msg)? {
                inserted += 1;
            }
        }
        tx.commit()?;
        harden_sqlite_files(&self.db_path);
        Ok(inserted)
    }

    pub fn upsert_history_conversation(
        &mut self,
        meta: Option<&ChatMetaUpdate>,
        msgs: &[NormalizedMessage],
        pushnames: &[(String, String)],
    ) -> Result<usize> {
        let tx = self.conn.transaction()?;
        if let Some(m) = meta {
            upsert_chat_meta_in_tx(&tx, m)?;
        }
        for (jid, pushname) in pushnames {
            upsert_contact_pushname_in_tx(&tx, jid, pushname)?;
        }
        let mut inserted = 0usize;
        for msg in msgs {
            if insert_message_in_tx(&tx, msg)? {
                inserted += 1;
            }
        }
        tx.commit()?;
        harden_sqlite_files(&self.db_path);
        Ok(inserted)
    }

    pub fn apply_edit(&self, chat_jid: &str, target_id: &str, new_body: &str) -> Result<usize> {
        let changed = self.conn.execute(
            "UPDATE messages SET body = ?1, is_edited = 1 WHERE chat_jid = ?2 AND id = ?3 AND is_revoked = 0",
            params![new_body, chat_jid, target_id],
        )?;
        Ok(changed)
    }

    pub fn apply_revoke(&self, chat_jid: &str, target_id: &str) -> Result<usize> {
        let changed = self.conn.execute(
            "UPDATE messages SET body = '[Message revoked]', is_revoked = 1 WHERE chat_jid = ?1 AND id = ?2",
            params![chat_jid, target_id],
        )?;
        Ok(changed)
    }

    pub fn upsert_contact_info(
        &self,
        jid: &str,
        lid: Option<&str>,
        phone: Option<&str>,
        full_name: Option<&str>,
        push_name: Option<&str>,
    ) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        self.conn.execute(
            "INSERT INTO contacts (jid, lid, phone, push_name, full_name, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6)
             ON CONFLICT(jid) DO UPDATE SET
                lid = COALESCE(NULLIF(excluded.lid, ''), contacts.lid),
                phone = COALESCE(NULLIF(excluded.phone, ''), contacts.phone),
                push_name = COALESCE(NULLIF(excluded.push_name, ''), contacts.push_name),
                full_name = COALESCE(NULLIF(excluded.full_name, ''), contacts.full_name),
                updated_at = excluded.updated_at",
            params![jid, lid, phone, push_name, full_name, now],
        )?;
        // Also mirror contact name into direct chat title when missing/outdated.
        if let Some(name) = full_name.or(push_name).filter(|s| !s.trim().is_empty()) {
            let _ = self.conn.execute(
                "INSERT INTO chats (jid, name, is_group, updated_at)
                 VALUES (?1, ?2, 0, ?3)
                 ON CONFLICT(jid) DO UPDATE SET
                    name = COALESCE(NULLIF(excluded.name, ''), chats.name),
                    updated_at = excluded.updated_at",
                params![jid, name, now],
            );
        }
        Ok(())
    }

    pub fn update_chat_subject(&self, group_jid: &str, subject: &str, ts: i64) -> Result<()> {
        self.conn.execute(
            "INSERT INTO chats (jid, name, is_group, updated_at)
             VALUES (?1, ?2, 1, ?3)
             ON CONFLICT(jid) DO UPDATE SET
                name = excluded.name,
                is_group = 1,
                updated_at = excluded.updated_at",
            params![group_jid, subject, ts],
        )?;
        Ok(())
    }

    pub fn update_chat_flags(
        &self,
        chat_jid: &str,
        archived: Option<bool>,
        muted_until: Option<i64>,
        pinned: Option<bool>,
        marked_unread: Option<bool>,
        last_read_ts: Option<i64>,
    ) -> Result<()> {
        let now = chrono::Utc::now().timestamp();
        let is_group = if chat_jid.ends_with("@g.us") { 1 } else { 0 };
        self.conn.execute(
            "INSERT INTO chats (jid, is_group, is_archived, is_muted_until, is_pinned, marked_unread, last_read_ts, updated_at)
             VALUES (?1, ?2, COALESCE(?3, 0), COALESCE(?4, 0), COALESCE(?5, 0), COALESCE(?6, 0), COALESCE(?7, 0), ?8)
             ON CONFLICT(jid) DO UPDATE SET
                is_archived = COALESCE(?3, chats.is_archived),
                is_muted_until = COALESCE(?4, chats.is_muted_until),
                is_pinned = COALESCE(?5, chats.is_pinned),
                marked_unread = COALESCE(?6, chats.marked_unread),
                last_read_ts = MAX(chats.last_read_ts, COALESCE(?7, 0)),
                updated_at = ?8",
            params![
                chat_jid,
                is_group,
                archived.map(i64::from),
                muted_until,
                pinned.map(i64::from),
                marked_unread.map(i64::from),
                last_read_ts,
                now
            ],
        )?;
        Ok(())
    }

    pub fn checkpoint_wal(&self) -> Result<()> {
        let _ = self.conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE);");
        harden_sqlite_files(&self.db_path);
        Ok(())
    }
}

fn insert_message_in_tx(tx: &rusqlite::Transaction<'_>, msg: &NormalizedMessage) -> Result<bool> {
    let mentions_json = serde_json::to_string(&msg.mentions).unwrap_or_else(|_| "[]".to_string());
    let rows = tx.execute(
        "INSERT OR IGNORE INTO messages (
            id, chat_jid, sender_jid, sender_name, is_from_me, is_group, timestamp,
            msg_type, body, media_mime, media_filename, quoted_msg_id, quoted_sender,
            quoted_snippet, mentions_json, is_forwarded, is_edited, is_revoked
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18)",
        params![
            msg.id,
            msg.chat_jid,
            msg.sender_jid,
            msg.sender_name,
            i64::from(msg.is_from_me),
            i64::from(msg.is_group),
            msg.timestamp,
            msg.msg_type,
            msg.body,
            msg.media_mime,
            msg.media_filename,
            msg.quoted_msg_id,
            msg.quoted_sender,
            msg.quoted_snippet,
            mentions_json,
            i64::from(msg.is_forwarded),
            i64::from(msg.is_edited),
            i64::from(msg.is_revoked),
        ],
    )?;

    let now = chrono::Utc::now().timestamp();
    let me_ts = if msg.is_from_me { msg.timestamp } else { 0 };
    // Pure emoji reactions shouldn't mark a chat as awaiting your reply.
    let other_ts = if !msg.is_from_me && msg.msg_type != "reaction" {
        msg.timestamp
    } else {
        0
    };
    let chat_name_hint = if !msg.is_group && !msg.is_from_me {
        msg.sender_name.as_deref()
    } else {
        None
    };

    tx.execute(
        "INSERT INTO chats (
            jid, name, is_group, last_message_ts, last_from_me_ts, last_from_other_ts, updated_at
        ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
        ON CONFLICT(jid) DO UPDATE SET
            name = COALESCE(NULLIF(chats.name, ''), excluded.name),
            is_group = MAX(chats.is_group, excluded.is_group),
            last_message_ts = MAX(chats.last_message_ts, excluded.last_message_ts),
            last_from_me_ts = MAX(chats.last_from_me_ts, excluded.last_from_me_ts),
            last_from_other_ts = MAX(chats.last_from_other_ts, excluded.last_from_other_ts),
            updated_at = excluded.updated_at",
        params![
            msg.chat_jid,
            chat_name_hint,
            i64::from(msg.is_group),
            msg.timestamp,
            me_ts,
            other_ts,
            now
        ],
    )?;

    if !msg.is_from_me && msg.sender_jid != "me" && !msg.sender_jid.is_empty() {
        let is_lid = msg.sender_jid.ends_with("@lid");
        let lid_val = if is_lid {
            Some(msg.sender_jid.as_str())
        } else {
            msg.sender_alt_jid
                .as_deref()
                .filter(|s| s.ends_with("@lid"))
        };
        let phone_val = if msg.sender_jid.ends_with("@s.whatsapp.net") {
            Some(jid_user_part(&msg.sender_jid))
        } else {
            msg.sender_alt_jid
                .as_deref()
                .filter(|s| s.ends_with("@s.whatsapp.net"))
                .map(jid_user_part)
        };
        tx.execute(
            "INSERT INTO contacts (jid, lid, phone, push_name, updated_at)
             VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(jid) DO UPDATE SET
                lid = COALESCE(NULLIF(excluded.lid, ''), contacts.lid),
                phone = COALESCE(NULLIF(excluded.phone, ''), contacts.phone),
                push_name = COALESCE(NULLIF(excluded.push_name, ''), contacts.push_name),
                updated_at = excluded.updated_at",
            params![msg.sender_jid, lid_val, phone_val, msg.sender_name, now],
        )?;
    }

    Ok(rows > 0)
}

fn upsert_chat_meta_in_tx(tx: &rusqlite::Transaction<'_>, m: &ChatMetaUpdate) -> Result<()> {
    let now = chrono::Utc::now().timestamp();
    tx.execute(
        "INSERT INTO chats (
            jid, name, is_group, is_archived, is_muted_until, is_pinned, marked_unread, unread_count, updated_at
        ) VALUES (?1, ?2, ?3, COALESCE(?4, 0), COALESCE(?5, 0), COALESCE(?6, 0), COALESCE(?7, 0), COALESCE(?8, 0), ?9)
        ON CONFLICT(jid) DO UPDATE SET
            name = COALESCE(NULLIF(excluded.name, ''), chats.name),
            is_group = MAX(chats.is_group, excluded.is_group),
            is_archived = COALESCE(?4, chats.is_archived),
            is_muted_until = COALESCE(?5, chats.is_muted_until),
            is_pinned = COALESCE(?6, chats.is_pinned),
            marked_unread = COALESCE(?7, chats.marked_unread),
            unread_count = COALESCE(?8, chats.unread_count),
            updated_at = excluded.updated_at",
        params![
            m.jid,
            m.name,
            i64::from(m.is_group),
            m.is_archived.map(i64::from),
            m.is_muted_until,
            m.is_pinned.map(i64::from),
            m.marked_unread.map(i64::from),
            m.unread_count,
            now,
        ],
    )?;
    Ok(())
}

fn upsert_contact_pushname_in_tx(
    tx: &rusqlite::Transaction<'_>,
    jid: &str,
    pushname: &str,
) -> Result<()> {
    let norm = normalize_jid_string(jid);
    if norm.is_empty() || pushname.trim().is_empty() {
        return Ok(());
    }
    let now = chrono::Utc::now().timestamp();
    let lid = norm.ends_with("@lid").then_some(norm.as_str());
    let phone = norm
        .ends_with("@s.whatsapp.net")
        .then(|| jid_user_part(&norm));
    tx.execute(
        "INSERT INTO contacts (jid, lid, phone, push_name, updated_at)
         VALUES (?1, ?2, ?3, ?4, ?5)
         ON CONFLICT(jid) DO UPDATE SET
            push_name = COALESCE(NULLIF(excluded.push_name, ''), contacts.push_name),
            updated_at = excluded.updated_at",
        params![norm, lid, phone, pushname.trim(), now],
    )?;
    Ok(())
}

/// Read-only query handle to `archive.db` used by `mcp`, `status`, and `recap`.
pub struct ArchiveReader {
    conn: Connection,
}

impl ArchiveReader {
    pub fn open_readonly(path: &Path) -> Result<Self> {
        let conn = Connection::open_with_flags(
            path,
            OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_NO_MUTEX,
        )
        .with_context(|| format!("Failed to open archive DB read-only at {}", path.display()))?;
        conn.busy_timeout(Duration::from_secs(5))?;
        conn.execute_batch("PRAGMA query_only = ON;")?;
        Ok(Self { conn })
    }

    pub fn get_sync_status(&self) -> Result<SyncStatus> {
        let mut state = HashMap::new();
        let mut stmt = self
            .conn
            .prepare("SELECT key, value, updated_at FROM sync_state")?;
        let rows = stmt.query_map([], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
            ))
        })?;
        for r in rows {
            let (k, v, ts) = r?;
            state.insert(k, (v, ts));
        }

        let total_messages: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM messages", [], |r| r.get(0))?;
        let total_chats: i64 = self
            .conn
            .query_row("SELECT COUNT(*) FROM chats", [], |r| r.get(0))?;
        let total_contacts: i64 =
            self.conn
                .query_row("SELECT COUNT(*) FROM contacts", [], |r| r.get(0))?;
        let newest_message_ts: Option<i64> =
            self.conn
                .query_row("SELECT MAX(timestamp) FROM messages", [], |r| r.get(0))?;

        Ok(SyncStatus {
            archive_exists: true,
            connection_status: state
                .get("status")
                .map(|(v, _)| v.clone())
                .unwrap_or_else(|| "unknown".to_string()),
            status_updated_at: state.get("status").map(|(_, ts)| *ts),
            own_jid: state.get("own_jid").map(|(v, _)| v.clone()),
            own_lid: state.get("own_lid").map(|(v, _)| v.clone()),
            last_connected_at: state
                .get("last_connected_at")
                .and_then(|(v, _)| v.parse::<i64>().ok()),
            last_history_sync_at: state
                .get("last_history_sync_at")
                .and_then(|(v, _)| v.parse::<i64>().ok()),
            last_error: state.get("last_error").map(|(v, _)| v.clone()),
            total_messages,
            total_chats,
            total_contacts,
            newest_message_ts,
            newest_message_iso: newest_message_ts.map(format_ts_iso),
        })
    }

    fn owner_identities(&self) -> (Option<String>, Option<String>) {
        let own_jid = self
            .conn
            .query_row(
                "SELECT value FROM sync_state WHERE key = 'own_jid'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten();
        let own_lid = self
            .conn
            .query_row(
                "SELECT value FROM sync_state WHERE key = 'own_lid'",
                [],
                |r| r.get::<_, String>(0),
            )
            .optional()
            .ok()
            .flatten();
        (own_jid, own_lid)
    }

    pub fn list_chats(
        &self,
        filter: &ChatFilter,
        query: Option<&str>,
        include_archived: bool,
        only_groups: Option<bool>,
        limit: usize,
        offset: usize,
    ) -> Result<Vec<ChatSummary>> {
        let mut stmt = self.conn.prepare(
            "SELECT
                c.jid,
                COALESCE(NULLIF(c.name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), c.jid) AS display_name,
                c.is_group,
                c.is_archived,
                c.is_muted_until,
                c.is_pinned,
                c.marked_unread,
                c.unread_count,
                c.last_message_ts,
                c.last_from_me_ts,
                c.last_from_other_ts,
                c.last_read_ts,
                lm.body,
                lm.sender_name,
                lm.sender_jid,
                lm.is_from_me
             FROM chats c
             LEFT JOIN contacts ct ON ct.jid = c.jid
             LEFT JOIN messages lm ON lm.rowid = (
                SELECT m.rowid FROM messages m
                WHERE m.chat_jid = c.jid
                ORDER BY m.timestamp DESC, m.rowid DESC
                LIMIT 1
             )
             ORDER BY c.is_pinned DESC, c.last_message_ts DESC",
        )?;

        let q_lower = query
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());

        let rows = stmt.query_map([], |r| {
            Ok(RawChatRow {
                jid: r.get(0)?,
                name: r.get(1)?,
                is_group: r.get::<_, i64>(2)? != 0,
                is_archived: r.get::<_, i64>(3)? != 0,
                is_muted_until: r.get(4)?,
                is_pinned: r.get::<_, i64>(5)? != 0,
                marked_unread: r.get::<_, i64>(6)? != 0,
                unread_count: r.get(7)?,
                last_message_ts: r.get(8)?,
                last_from_me_ts: r.get(9)?,
                last_from_other_ts: r.get(10)?,
                last_read_ts: r.get(11)?,
                last_body: r.get(12)?,
                last_sender_name: r.get(13)?,
                last_sender_jid: r.get(14)?,
                last_is_from_me: r.get::<_, Option<i64>>(15)?.unwrap_or(0) != 0,
            })
        })?;

        let now = chrono::Utc::now().timestamp();
        let mut results = Vec::new();
        let mut skipped = 0usize;
        for row in rows {
            let row = row?;
            if !filter.is_allowed(&row.jid) {
                continue;
            }
            if !include_archived && row.is_archived {
                continue;
            }
            if let Some(grp) = only_groups
                && row.is_group != grp
            {
                continue;
            }
            if let Some(ref q) = q_lower {
                let name_match = row.name.to_ascii_lowercase().contains(q);
                let jid_match = row.jid.to_ascii_lowercase().contains(q);
                if !name_match && !jid_match {
                    continue;
                }
            }
            if skipped < offset {
                skipped += 1;
                continue;
            }
            let unreplied = row.last_from_other_ts > row.last_from_me_ts;
            results.push(ChatSummary {
                jid: row.jid,
                name: fence_untrusted(&row.name, SNIPPET_MAX_CHARS),
                is_group: row.is_group,
                is_archived: row.is_archived,
                is_muted: row.is_muted_until > now,
                is_pinned: row.is_pinned,
                marked_unread: row.marked_unread,
                unread_count: row.unread_count,
                unreplied,
                last_message_ts: row.last_message_ts,
                last_message_iso: (row.last_message_ts > 0)
                    .then(|| format_ts_iso(row.last_message_ts)),
                last_from_me_ts: row.last_from_me_ts,
                last_from_other_ts: row.last_from_other_ts,
                last_read_ts: row.last_read_ts,
                last_message_preview: fence_optional(row.last_body.as_deref(), SNIPPET_MAX_CHARS),
                last_sender: fence_optional(
                    row.last_sender_name
                        .as_deref()
                        .or(row.last_sender_jid.as_deref()),
                    120,
                ),
                last_is_from_me: row.last_is_from_me,
            });
            if results.len() >= limit {
                break;
            }
        }
        Ok(results)
    }

    pub fn list_unreplied(
        &self,
        filter: &ChatFilter,
        since_ts: i64,
        include_all_groups: bool,
        include_muted: bool,
        limit: usize,
    ) -> Result<Vec<UnrepliedChat>> {
        let (own_jid, own_lid) = self.owner_identities();
        let now = chrono::Utc::now().timestamp();

        let mut stmt = self.conn.prepare(
            "SELECT
                c.jid,
                COALESCE(NULLIF(c.name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), c.jid) AS display_name,
                c.is_group,
                c.is_muted_until,
                c.last_from_me_ts,
                c.last_from_other_ts
             FROM chats c
             LEFT JOIN contacts ct ON ct.jid = c.jid
             WHERE c.is_archived = 0
               AND c.last_from_other_ts > c.last_from_me_ts
               AND c.last_from_other_ts >= ?1
             ORDER BY c.last_from_other_ts DESC",
        )?;

        let candidates: Vec<(String, String, bool, i64, i64, i64)> = stmt
            .query_map([since_ts], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, i64>(2)? != 0,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let mut msg_stmt = self.conn.prepare(
            "SELECT
                m.id,
                m.sender_jid,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid) AS resolved_sender,
                m.timestamp,
                m.msg_type,
                m.body,
                m.mentions_json,
                m.quoted_sender,
                m.quoted_msg_id
             FROM messages m
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.chat_jid = ?1
               AND m.is_from_me = 0
               AND m.msg_type != 'reaction'
               AND m.timestamp > ?2
               AND m.timestamp >= ?3
             ORDER BY m.timestamp DESC, m.rowid DESC
             LIMIT 50",
        )?;

        let mut out = Vec::new();
        for (chat_jid, chat_name, is_group, muted_until, last_me_ts, last_other_ts) in candidates {
            if !filter.is_allowed(&chat_jid) {
                continue;
            }
            if !include_muted && muted_until > now {
                continue;
            }

            struct PendingIncomingRow {
                msg_id: String,
                sender_jid: String,
                sender_name: String,
                ts: i64,
                msg_type: String,
                body: String,
                mentions_json: String,
                quoted_sender: Option<String>,
                quoted_msg_id: Option<String>,
            }

            let pending_rows: Vec<PendingIncomingRow> = msg_stmt
                .query_map(params![chat_jid, last_me_ts, since_ts], |r| {
                    Ok(PendingIncomingRow {
                        msg_id: r.get(0)?,
                        sender_jid: r.get(1)?,
                        sender_name: r.get(2)?,
                        ts: r.get(3)?,
                        msg_type: r.get(4)?,
                        body: r.get(5)?,
                        mentions_json: r.get(6)?,
                        quoted_sender: r.get(7)?,
                        quoted_msg_id: r.get(8)?,
                    })
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;

            if pending_rows.is_empty() {
                continue;
            }

            let mut mentions_owner = false;
            let mut previews = Vec::new();
            let pending_len = pending_rows.len();
            let skip_older = pending_len.saturating_sub(5);
            for (idx, row) in pending_rows.into_iter().rev().enumerate() {
                let is_mention = self.is_message_addressing_owner(
                    &chat_jid,
                    &row.mentions_json,
                    row.quoted_sender.as_deref(),
                    row.quoted_msg_id.as_deref(),
                    own_jid.as_deref(),
                    own_lid.as_deref(),
                );
                if is_mention {
                    mentions_owner = true;
                }
                if idx >= skip_older {
                    previews.push(MessageEntry {
                        id: row.msg_id,
                        chat_jid: chat_jid.clone(),
                        chat_name: None,
                        sender_jid: row.sender_jid,
                        sender_name: fence_untrusted(&row.sender_name, 120),
                        is_from_me: false,
                        is_group,
                        timestamp: row.ts,
                        timestamp_iso: format_ts_iso(row.ts),
                        msg_type: row.msg_type,
                        body: fence_untrusted(&row.body, SNIPPET_MAX_CHARS),
                        quoted_snippet: None,
                        mentions_owner: is_mention,
                        is_edited: false,
                        is_revoked: false,
                    });
                }
            }

            if is_group && !include_all_groups && !mentions_owner {
                continue;
            }

            let pending_count: i64 = self.conn.query_row(
                "SELECT COUNT(*) FROM messages WHERE chat_jid = ?1 AND is_from_me = 0 AND msg_type != 'reaction' AND timestamp > ?2 AND timestamp >= ?3",
                params![chat_jid, last_me_ts, since_ts],
                |r| r.get(0),
            )?;

            out.push(UnrepliedChat {
                chat_jid,
                chat_name: fence_untrusted(&chat_name, SNIPPET_MAX_CHARS),
                is_group,
                mentions_or_replies_owner: mentions_owner,
                pending_incoming_count: pending_count,
                last_incoming_ts: last_other_ts,
                last_incoming_iso: format_ts_iso(last_other_ts),
                last_from_me_ts: last_me_ts,
                latest_messages: previews,
            });
        }

        out.sort_by(|a, b| {
            b.mentions_or_replies_owner
                .cmp(&a.mentions_or_replies_owner)
                .then_with(|| b.last_incoming_ts.cmp(&a.last_incoming_ts))
        });
        out.truncate(limit);
        Ok(out)
    }

    pub fn daily_recap(
        &self,
        filter: &ChatFilter,
        since_ts: i64,
        until_ts: i64,
        only_unreplied: bool,
        max_chats: usize,
        max_messages_per_chat: usize,
    ) -> Result<DailyRecap> {
        let (own_jid, own_lid) = self.owner_identities();
        let mut stmt = self.conn.prepare(
            "SELECT
                m.id,
                m.chat_jid,
                COALESCE(NULLIF(c.name, ''), m.chat_jid) AS chat_name,
                c.is_group,
                c.last_from_me_ts,
                c.last_from_other_ts,
                m.sender_jid,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid) AS resolved_sender,
                m.is_from_me,
                m.timestamp,
                m.msg_type,
                m.body,
                m.mentions_json,
                m.quoted_sender,
                m.quoted_msg_id,
                m.is_edited,
                m.is_revoked
             FROM messages m
             JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.timestamp >= ?1 AND m.timestamp <= ?2
             ORDER BY m.timestamp ASC, m.rowid ASC",
        )?;

        struct Accum {
            chat_name: String,
            is_group: bool,
            unreplied: bool,
            incoming_count: usize,
            outgoing_count: usize,
            mentions_owner_count: usize,
            last_ts: i64,
            participants: BTreeSet<String>,
            messages: Vec<MessageEntry>,
        }

        let mut by_chat: HashMap<String, Accum> = HashMap::new();
        let mut total_messages = 0usize;

        let rows = stmt.query_map(params![since_ts, until_ts], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, i64>(3)? != 0,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, String>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, i64>(8)? != 0,
                r.get::<_, i64>(9)?,
                r.get::<_, String>(10)?,
                r.get::<_, String>(11)?,
                r.get::<_, String>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, Option<String>>(14)?,
                r.get::<_, i64>(15)? != 0,
                r.get::<_, i64>(16)? != 0,
            ))
        })?;

        for row in rows {
            let (
                id,
                chat_jid,
                chat_name,
                is_group,
                last_from_me_ts,
                last_from_other_ts,
                sender_jid,
                sender_name,
                is_from_me,
                timestamp,
                msg_type,
                body,
                mentions_json,
                quoted_sender,
                quoted_msg_id,
                is_edited,
                is_revoked,
            ) = row?;

            if !filter.is_allowed(&chat_jid) {
                continue;
            }
            let unreplied = last_from_other_ts > last_from_me_ts;
            if only_unreplied && !unreplied {
                continue;
            }

            let mentions_owner = !is_from_me
                && self.is_message_addressing_owner(
                    &chat_jid,
                    &mentions_json,
                    quoted_sender.as_deref(),
                    quoted_msg_id.as_deref(),
                    own_jid.as_deref(),
                    own_lid.as_deref(),
                );

            total_messages += 1;
            let acc = by_chat.entry(chat_jid.clone()).or_insert_with(|| Accum {
                chat_name,
                is_group,
                unreplied,
                incoming_count: 0,
                outgoing_count: 0,
                mentions_owner_count: 0,
                last_ts: timestamp,
                participants: BTreeSet::new(),
                messages: Vec::new(),
            });

            if is_from_me {
                acc.outgoing_count += 1;
            } else {
                acc.incoming_count += 1;
                acc.participants.insert(fence_untrusted(&sender_name, 80));
            }
            if mentions_owner {
                acc.mentions_owner_count += 1;
            }
            if timestamp > acc.last_ts {
                acc.last_ts = timestamp;
            }
            acc.messages.push(MessageEntry {
                id,
                chat_jid,
                chat_name: None,
                sender_jid,
                sender_name: fence_untrusted(&sender_name, 120),
                is_from_me,
                is_group,
                timestamp,
                timestamp_iso: format_ts_iso(timestamp),
                msg_type,
                body: fence_untrusted(&body, SNIPPET_MAX_CHARS),
                quoted_snippet: None,
                mentions_owner,
                is_edited,
                is_revoked,
            });
        }

        let total_chats = by_chat.len();
        let unreplied_chats = by_chat.values().filter(|c| c.unreplied).count();

        let mut chats: Vec<RecapChat> = by_chat
            .into_iter()
            .map(|(chat_jid, mut acc)| {
                let omitted = acc.messages.len().saturating_sub(max_messages_per_chat);
                if omitted > 0 {
                    acc.messages = acc.messages.split_off(omitted);
                }
                RecapChat {
                    chat_jid,
                    chat_name: fence_untrusted(&acc.chat_name, SNIPPET_MAX_CHARS),
                    is_group: acc.is_group,
                    unreplied: acc.unreplied,
                    incoming_count: acc.incoming_count,
                    outgoing_count: acc.outgoing_count,
                    mentions_owner_count: acc.mentions_owner_count,
                    last_ts: acc.last_ts,
                    last_iso: format_ts_iso(acc.last_ts),
                    participants: acc.participants.into_iter().take(12).collect(),
                    omitted_older_messages: omitted,
                    recent_messages: acc.messages,
                }
            })
            .collect();

        chats.sort_by(|a, b| {
            b.mentions_owner_count
                .cmp(&a.mentions_owner_count)
                .then_with(|| b.unreplied.cmp(&a.unreplied))
                .then_with(|| b.last_ts.cmp(&a.last_ts))
        });
        chats.truncate(max_chats);

        Ok(DailyRecap {
            since_ts,
            since_iso: format_ts_iso(since_ts),
            until_ts,
            until_iso: format_ts_iso(until_ts),
            total_chats,
            total_messages,
            unreplied_chats,
            chats,
        })
    }

    pub fn list_mentions(
        &self,
        filter: &ChatFilter,
        since_ts: i64,
        only_unreplied: bool,
        limit: usize,
    ) -> Result<Vec<MentionItem>> {
        let (own_jid, own_lid) = self.owner_identities();
        let mut stmt = self.conn.prepare(
            "SELECT
                m.rowid,
                m.id,
                m.chat_jid,
                COALESCE(NULLIF(c.name, ''), m.chat_jid) AS chat_name,
                m.sender_jid,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid) AS resolved_sender,
                m.timestamp,
                m.msg_type,
                m.body,
                m.mentions_json,
                m.quoted_sender,
                m.quoted_msg_id,
                m.quoted_snippet,
                EXISTS (
                    SELECT 1 FROM messages r
                    WHERE r.chat_jid = m.chat_jid
                      AND r.is_from_me = 1
                      AND (r.timestamp > m.timestamp OR (r.timestamp = m.timestamp AND r.rowid > m.rowid))
                ) AS replied_after
             FROM messages m
             JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.is_from_me = 0
               AND m.msg_type != 'reaction'
               AND m.timestamp >= ?1
             ORDER BY m.timestamp DESC, m.rowid DESC",
        )?;

        let rows = stmt.query_map([since_ts], |r| {
            Ok((
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, String>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, String>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, Option<String>>(10)?,
                r.get::<_, Option<String>>(11)?,
                r.get::<_, Option<String>>(12)?,
                r.get::<_, i64>(13)? != 0,
            ))
        })?;

        let mut items = Vec::new();
        for row in rows {
            let (
                id,
                chat_jid,
                chat_name,
                sender_jid,
                sender_name,
                timestamp,
                msg_type,
                body,
                mentions_json,
                quoted_sender,
                quoted_msg_id,
                quoted_snippet,
                replied_after,
            ) = row?;

            if !filter.is_allowed(&chat_jid) {
                continue;
            }
            if only_unreplied && replied_after {
                continue;
            }
            if !self.is_message_addressing_owner(
                &chat_jid,
                &mentions_json,
                quoted_sender.as_deref(),
                quoted_msg_id.as_deref(),
                own_jid.as_deref(),
                own_lid.as_deref(),
            ) {
                continue;
            }

            items.push(MentionItem {
                id,
                chat_jid,
                chat_name: fence_untrusted(&chat_name, SNIPPET_MAX_CHARS),
                sender_jid,
                sender_name: fence_untrusted(&sender_name, 120),
                timestamp,
                timestamp_iso: format_ts_iso(timestamp),
                msg_type,
                body: fence_untrusted(&body, DEFAULT_MAX_BODY_CHARS),
                quoted_snippet: fence_optional(quoted_snippet.as_deref(), SNIPPET_MAX_CHARS),
                replied_after,
            });

            if items.len() >= limit {
                break;
            }
        }

        Ok(items)
    }

    pub fn search_messages(
        &self,
        filter: &ChatFilter,
        params: &SearchParams,
    ) -> Result<Vec<MessageEntry>> {
        let Some(fts_query) = sanitize_fts5_query(&params.query) else {
            return Ok(Vec::new());
        };
        let (own_jid, own_lid) = self.owner_identities();

        let mut sql = String::from(
            "SELECT
                m.id,
                m.chat_jid,
                COALESCE(NULLIF(c.name, ''), m.chat_jid) AS chat_name,
                m.sender_jid,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid) AS resolved_sender,
                m.is_from_me,
                m.is_group,
                m.timestamp,
                m.msg_type,
                m.body,
                m.quoted_snippet,
                m.mentions_json,
                m.quoted_sender,
                m.quoted_msg_id,
                m.is_edited,
                m.is_revoked
             FROM messages_fts f
             JOIN messages m ON m.rowid = f.rowid
             LEFT JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE messages_fts MATCH ?",
        );
        let mut bind_vals: Vec<Value> = vec![Value::Text(fts_query)];

        if let Some(ref chat_jid) = params.chat_jid {
            sql.push_str(" AND m.chat_jid = ?");
            bind_vals.push(Value::Text(normalize_jid_string(chat_jid)));
        }
        if let Some(from_me) = params.from_me {
            sql.push_str(" AND m.is_from_me = ?");
            bind_vals.push(Value::Integer(i64::from(from_me)));
        }
        if let Some(ref msg_type) = params.msg_type {
            sql.push_str(" AND m.msg_type = ?");
            bind_vals.push(Value::Text(msg_type.clone()));
        }
        if let Some(after) = params.after_ts {
            sql.push_str(" AND m.timestamp >= ?");
            bind_vals.push(Value::Integer(after));
        }
        if let Some(before) = params.before_ts {
            sql.push_str(" AND m.timestamp <= ?");
            bind_vals.push(Value::Integer(before));
        }
        sql.push_str(" ORDER BY bm25(messages_fts), m.timestamp DESC");

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_vals.iter()), |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)? != 0,
                r.get::<_, i64>(6)? != 0,
                r.get::<_, i64>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, Option<String>>(10)?,
                r.get::<_, String>(11)?,
                r.get::<_, Option<String>>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, i64>(14)? != 0,
                r.get::<_, i64>(15)? != 0,
            ))
        })?;

        let sender_q = params
            .sender_query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());

        let mut out = Vec::new();
        let mut skipped = 0usize;
        for row in rows {
            let (
                id,
                chat_jid,
                chat_name,
                sender_jid,
                sender_name,
                is_from_me,
                is_group,
                timestamp,
                msg_type,
                body,
                quoted_snippet,
                mentions_json,
                quoted_sender,
                quoted_msg_id,
                is_edited,
                is_revoked,
            ) = row?;

            if !filter.is_allowed(&chat_jid) {
                continue;
            }
            if let Some(ref sq) = sender_q
                && !sender_name.to_ascii_lowercase().contains(sq)
                && !sender_jid.to_ascii_lowercase().contains(sq)
            {
                continue;
            }
            if skipped < params.offset {
                skipped += 1;
                continue;
            }
            let mentions_owner = self.is_message_addressing_owner(
                &chat_jid,
                &mentions_json,
                quoted_sender.as_deref(),
                quoted_msg_id.as_deref(),
                own_jid.as_deref(),
                own_lid.as_deref(),
            );
            out.push(MessageEntry {
                id,
                chat_jid,
                chat_name: Some(fence_untrusted(&chat_name, SNIPPET_MAX_CHARS)),
                sender_jid,
                sender_name: fence_untrusted(&sender_name, 120),
                is_from_me,
                is_group,
                timestamp,
                timestamp_iso: format_ts_iso(timestamp),
                msg_type,
                body: fence_untrusted(&body, DEFAULT_MAX_BODY_CHARS),
                quoted_snippet: fence_optional(quoted_snippet.as_deref(), SNIPPET_MAX_CHARS),
                mentions_owner,
                is_edited,
                is_revoked,
            });
            if out.len() >= params.limit {
                break;
            }
        }
        Ok(out)
    }

    pub fn list_messages(
        &self,
        filter: &ChatFilter,
        params: &ListMessagesParams,
    ) -> Result<Vec<MessageEntry>> {
        let (own_jid, own_lid) = self.owner_identities();
        let mut sql = String::from(
            "SELECT
                m.id,
                m.chat_jid,
                COALESCE(NULLIF(c.name, ''), m.chat_jid) AS chat_name,
                m.sender_jid,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid) AS resolved_sender,
                m.is_from_me,
                m.is_group,
                m.timestamp,
                m.msg_type,
                m.body,
                m.quoted_snippet,
                m.mentions_json,
                m.quoted_sender,
                m.quoted_msg_id,
                m.is_edited,
                m.is_revoked
             FROM messages m
             LEFT JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE 1=1",
        );
        let mut bind_vals: Vec<Value> = Vec::new();
        if let Some(ref chat_jid) = params.chat_jid {
            sql.push_str(" AND m.chat_jid = ?");
            bind_vals.push(Value::Text(normalize_jid_string(chat_jid)));
        }
        if let Some(from_me) = params.from_me {
            sql.push_str(" AND m.is_from_me = ?");
            bind_vals.push(Value::Integer(i64::from(from_me)));
        }
        if let Some(after) = params.after_ts {
            sql.push_str(" AND m.timestamp >= ?");
            bind_vals.push(Value::Integer(after));
        }
        if let Some(before) = params.before_ts {
            sql.push_str(" AND m.timestamp <= ?");
            bind_vals.push(Value::Integer(before));
        }
        if params.ascending {
            sql.push_str(" ORDER BY m.timestamp ASC, m.rowid ASC");
        } else {
            sql.push_str(" ORDER BY m.timestamp DESC, m.rowid DESC");
        }

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_vals.iter()), |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)? != 0,
                r.get::<_, i64>(6)? != 0,
                r.get::<_, i64>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, String>(9)?,
                r.get::<_, Option<String>>(10)?,
                r.get::<_, String>(11)?,
                r.get::<_, Option<String>>(12)?,
                r.get::<_, Option<String>>(13)?,
                r.get::<_, i64>(14)? != 0,
                r.get::<_, i64>(15)? != 0,
            ))
        })?;

        let sender_q = params
            .sender_query
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| s.to_ascii_lowercase());

        let mut out = Vec::new();
        let mut skipped = 0usize;
        for row in rows {
            let (
                id,
                chat_jid,
                chat_name,
                sender_jid,
                sender_name,
                is_from_me,
                is_group,
                timestamp,
                msg_type,
                body,
                quoted_snippet,
                mentions_json,
                quoted_sender,
                quoted_msg_id,
                is_edited,
                is_revoked,
            ) = row?;

            if !filter.is_allowed(&chat_jid) {
                continue;
            }
            if let Some(ref sq) = sender_q
                && !sender_name.to_ascii_lowercase().contains(sq)
                && !sender_jid.to_ascii_lowercase().contains(sq)
            {
                continue;
            }
            if skipped < params.offset {
                skipped += 1;
                continue;
            }
            let mentions_owner = self.is_message_addressing_owner(
                &chat_jid,
                &mentions_json,
                quoted_sender.as_deref(),
                quoted_msg_id.as_deref(),
                own_jid.as_deref(),
                own_lid.as_deref(),
            );
            out.push(MessageEntry {
                id,
                chat_jid,
                chat_name: Some(fence_untrusted(&chat_name, SNIPPET_MAX_CHARS)),
                sender_jid,
                sender_name: fence_untrusted(&sender_name, 120),
                is_from_me,
                is_group,
                timestamp,
                timestamp_iso: format_ts_iso(timestamp),
                msg_type,
                body: fence_untrusted(&body, DEFAULT_MAX_BODY_CHARS),
                quoted_snippet: fence_optional(quoted_snippet.as_deref(), SNIPPET_MAX_CHARS),
                mentions_owner,
                is_edited,
                is_revoked,
            });
            if out.len() >= params.limit {
                break;
            }
        }
        Ok(out)
    }

    pub fn get_message_context(
        &self,
        filter: &ChatFilter,
        chat_jid: &str,
        message_id: &str,
        before: usize,
        after: usize,
    ) -> Result<Option<MessageContextResult>> {
        let norm_chat = normalize_jid_string(chat_jid);
        if !filter.is_allowed(&norm_chat) {
            return Ok(None);
        }
        let target_row: Option<(i64, i64)> = self
            .conn
            .query_row(
                "SELECT rowid, timestamp FROM messages WHERE chat_jid = ?1 AND id = ?2",
                params![norm_chat, message_id.trim()],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((target_rowid, target_ts)) = target_row else {
            return Ok(None);
        };

        let mut before_msgs =
            self.query_window_messages(&norm_chat, target_ts, target_rowid, before, true)?;
        before_msgs.reverse();
        let target_msgs = self.query_exact_message(&norm_chat, target_rowid)?;
        let after_msgs =
            self.query_window_messages(&norm_chat, target_ts, target_rowid, after, false)?;

        Ok(Some(MessageContextResult {
            chat_jid: norm_chat,
            target_message_id: message_id.trim().to_string(),
            before: before_msgs,
            target: target_msgs,
            after: after_msgs,
        }))
    }

    fn query_window_messages(
        &self,
        chat_jid: &str,
        target_ts: i64,
        target_rowid: i64,
        limit: usize,
        is_before: bool,
    ) -> Result<Vec<MessageEntry>> {
        if limit == 0 {
            return Ok(Vec::new());
        }
        let sql = if is_before {
            "SELECT
                m.id, m.chat_jid, COALESCE(NULLIF(c.name, ''), m.chat_jid),
                m.sender_jid, COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid),
                m.is_from_me, m.is_group, m.timestamp, m.msg_type, m.body, m.quoted_snippet, m.is_edited, m.is_revoked
             FROM messages m
             LEFT JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.chat_jid = ?1 AND (m.timestamp < ?2 OR (m.timestamp = ?2 AND m.rowid < ?3))
             ORDER BY m.timestamp DESC, m.rowid DESC
             LIMIT ?4"
        } else {
            "SELECT
                m.id, m.chat_jid, COALESCE(NULLIF(c.name, ''), m.chat_jid),
                m.sender_jid, COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid),
                m.is_from_me, m.is_group, m.timestamp, m.msg_type, m.body, m.quoted_snippet, m.is_edited, m.is_revoked
             FROM messages m
             LEFT JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.chat_jid = ?1 AND (m.timestamp > ?2 OR (m.timestamp = ?2 AND m.rowid > ?3))
             ORDER BY m.timestamp ASC, m.rowid ASC
             LIMIT ?4"
        };
        let mut stmt = self.conn.prepare(sql)?;
        let rows = stmt
            .query_map(
                params![chat_jid, target_ts, target_rowid, limit as i64],
                map_simple_message_entry,
            )?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        Ok(rows)
    }

    fn query_exact_message(&self, chat_jid: &str, rowid: i64) -> Result<Option<MessageEntry>> {
        let mut stmt = self.conn.prepare(
            "SELECT
                m.id, m.chat_jid, COALESCE(NULLIF(c.name, ''), m.chat_jid),
                m.sender_jid, COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid),
                m.is_from_me, m.is_group, m.timestamp, m.msg_type, m.body, m.quoted_snippet, m.is_edited, m.is_revoked
             FROM messages m
             LEFT JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.chat_jid = ?1 AND m.rowid = ?2",
        )?;
        stmt.query_row(params![chat_jid, rowid], map_simple_message_entry)
            .optional()
            .map_err(Into::into)
    }

    pub fn search_contacts(
        &self,
        filter: &ChatFilter,
        query: &str,
        limit: usize,
    ) -> Result<Vec<ContactEntry>> {
        let q_trim = query.trim();
        let like_pattern = format!("%{}%", q_trim.to_ascii_lowercase());
        let mut stmt = self.conn.prepare(
            "SELECT
                ct.jid,
                ct.lid,
                ct.phone,
                ct.push_name,
                ct.full_name,
                ct.business_name
             FROM contacts ct
             WHERE (?1 = ''
                OR lower(ct.jid) LIKE ?2
                OR lower(COALESCE(ct.lid, '')) LIKE ?2
                OR lower(COALESCE(ct.phone, '')) LIKE ?2
                OR lower(COALESCE(ct.push_name, '')) LIKE ?2
                OR lower(COALESCE(ct.full_name, '')) LIKE ?2
                OR lower(COALESCE(ct.business_name, '')) LIKE ?2)
             ORDER BY COALESCE(ct.full_name, ct.push_name, ct.jid) ASC",
        )?;

        let mut seen = BTreeSet::new();
        let mut results = Vec::new();
        let rows = stmt.query_map(params![q_trim, like_pattern], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, Option<String>>(2)?,
                r.get::<_, Option<String>>(3)?,
                r.get::<_, Option<String>>(4)?,
                r.get::<_, Option<String>>(5)?,
            ))
        })?;

        for row in rows {
            let (jid, lid, phone, push_name, full_name, business_name) = row?;
            if !filter.is_allowed(&jid) {
                continue;
            }
            seen.insert(jid.clone());
            results.push(ContactEntry {
                jid,
                lid,
                phone,
                push_name: fence_optional(push_name.as_deref(), 120),
                full_name: fence_optional(full_name.as_deref(), 120),
                business_name: fence_optional(business_name.as_deref(), 120),
            });
            if results.len() >= limit {
                return Ok(results);
            }
        }

        // Also match named chats (e.g., groups or DMs not yet in contacts table).
        let mut chat_stmt = self.conn.prepare(
            "SELECT jid, name FROM chats
             WHERE (?1 = '' OR lower(jid) LIKE ?2 OR lower(COALESCE(name, '')) LIKE ?2)
             ORDER BY last_message_ts DESC",
        )?;
        let chat_rows = chat_stmt.query_map(params![q_trim, like_pattern], |r| {
            Ok((r.get::<_, String>(0)?, r.get::<_, Option<String>>(1)?))
        })?;
        for row in chat_rows {
            let (jid, name) = row?;
            if seen.contains(&jid) || !filter.is_allowed(&jid) {
                continue;
            }
            results.push(ContactEntry {
                jid,
                lid: None,
                phone: None,
                push_name: None,
                full_name: fence_optional(name.as_deref(), 120),
                business_name: None,
            });
            if results.len() >= limit {
                break;
            }
        }

        Ok(results)
    }

    pub fn get_action_candidates(
        &self,
        filter: &ChatFilter,
        since_ts: i64,
        chat_jid: Option<&str>,
        include_replied: bool,
        limit: usize,
    ) -> Result<Vec<ActionCandidate>> {
        let mut sql = String::from(
            "SELECT
                m.id,
                m.chat_jid,
                COALESCE(NULLIF(c.name, ''), m.chat_jid) AS chat_name,
                m.sender_jid,
                COALESCE(NULLIF(m.sender_name, ''), NULLIF(ct.full_name, ''), NULLIF(ct.push_name, ''), m.sender_jid) AS resolved_sender,
                m.is_from_me,
                m.is_group,
                m.timestamp,
                m.body,
                EXISTS (
                    SELECT 1 FROM messages r
                    WHERE r.chat_jid = m.chat_jid
                      AND r.is_from_me = 1
                      AND (r.timestamp > m.timestamp OR (r.timestamp = m.timestamp AND r.rowid > m.rowid))
                ) AS replied_after
             FROM messages m
             LEFT JOIN chats c ON c.jid = m.chat_jid
             LEFT JOIN contacts ct ON ct.jid = m.sender_jid
             WHERE m.timestamp >= ?1
               AND m.is_revoked = 0
               AND m.msg_type IN ('text', 'image', 'video', 'document', 'ptt', 'poll', 'event')",
        );
        let mut bind_vals: Vec<Value> = vec![Value::Integer(since_ts)];
        if let Some(cj) = chat_jid {
            sql.push_str(" AND m.chat_jid = ?");
            bind_vals.push(Value::Text(normalize_jid_string(cj)));
        }
        sql.push_str(" ORDER BY m.timestamp DESC, m.rowid DESC LIMIT 1500");

        let mut stmt = self.conn.prepare(&sql)?;
        let rows = stmt.query_map(rusqlite::params_from_iter(bind_vals.iter()), |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
                r.get::<_, i64>(5)? != 0,
                r.get::<_, i64>(6)? != 0,
                r.get::<_, i64>(7)?,
                r.get::<_, String>(8)?,
                r.get::<_, i64>(9)? != 0,
            ))
        })?;

        let mut out = Vec::new();
        for row in rows {
            let (
                id,
                chat_jid,
                chat_name,
                sender_jid,
                sender_name,
                is_from_me,
                is_group,
                timestamp,
                body,
                replied_after,
            ) = row?;

            if !filter.is_allowed(&chat_jid) {
                continue;
            }
            if !include_replied && !is_from_me && replied_after {
                continue;
            }
            let signals = detect_action_signals(&body, is_from_me);
            if signals.is_empty() {
                continue;
            }

            out.push(ActionCandidate {
                id,
                chat_jid,
                chat_name: fence_untrusted(&chat_name, SNIPPET_MAX_CHARS),
                sender_jid,
                sender_name: fence_untrusted(&sender_name, 120),
                direction: if is_from_me {
                    "outgoing_commitment"
                } else {
                    "incoming_request_or_question"
                },
                is_group,
                timestamp,
                timestamp_iso: format_ts_iso(timestamp),
                replied_after,
                matched_signals: signals,
                body: fence_untrusted(&body, DEFAULT_MAX_BODY_CHARS),
            });

            if out.len() >= limit {
                break;
            }
        }
        Ok(out)
    }

    fn is_message_addressing_owner(
        &self,
        chat_jid: &str,
        mentions_json: &str,
        quoted_sender: Option<&str>,
        quoted_msg_id: Option<&str>,
        own_jid: Option<&str>,
        own_lid: Option<&str>,
    ) -> bool {
        if let Ok(mentions) = serde_json::from_str::<Vec<String>>(mentions_json)
            && mentions
                .iter()
                .any(|m| matches_owner_identity(m, own_jid, own_lid))
        {
            return true;
        }
        if let Some(qs) = quoted_sender
            && matches_owner_identity(qs, own_jid, own_lid)
        {
            return true;
        }
        if let Some(qid) = quoted_msg_id {
            let is_mine: Option<i64> = self
                .conn
                .query_row(
                    "SELECT is_from_me FROM messages WHERE chat_jid = ?1 AND id = ?2",
                    params![chat_jid, qid],
                    |r| r.get(0),
                )
                .optional()
                .ok()
                .flatten();
            if is_mine == Some(1) {
                return true;
            }
        }
        false
    }
}

fn map_simple_message_entry(r: &rusqlite::Row<'_>) -> rusqlite::Result<MessageEntry> {
    let ts: i64 = r.get(7)?;
    let chat_name: String = r.get(2)?;
    let sender_name: String = r.get(4)?;
    let body: String = r.get(9)?;
    let quoted_snippet: Option<String> = r.get(10)?;
    Ok(MessageEntry {
        id: r.get(0)?,
        chat_jid: r.get(1)?,
        chat_name: Some(fence_untrusted(&chat_name, SNIPPET_MAX_CHARS)),
        sender_jid: r.get(3)?,
        sender_name: fence_untrusted(&sender_name, 120),
        is_from_me: r.get::<_, i64>(5)? != 0,
        is_group: r.get::<_, i64>(6)? != 0,
        timestamp: ts,
        timestamp_iso: format_ts_iso(ts),
        msg_type: r.get(8)?,
        body: fence_untrusted(&body, DEFAULT_MAX_BODY_CHARS),
        quoted_snippet: fence_optional(quoted_snippet.as_deref(), SNIPPET_MAX_CHARS),
        mentions_owner: false,
        is_edited: r.get::<_, i64>(11)? != 0,
        is_revoked: r.get::<_, i64>(12)? != 0,
    })
}

/// Sanitize raw user search text into a safe SQLite FTS5 query string.
/// Preserves quoted phrases while neutralizing syntax operators (`?`, `:`, `*`, `-`, `@`, etc.)
/// so malformed input never triggers SQLite FTS5 syntax errors.
pub fn sanitize_fts5_query(raw: &str) -> Option<String> {
    let mut clauses = Vec::new();
    let chars: Vec<char> = raw.chars().collect();
    let mut i = 0usize;

    while i < chars.len() {
        if chars[i] == '"' {
            i += 1;
            let start = i;
            while i < chars.len() && chars[i] != '"' {
                i += 1;
            }
            let inner: String = chars[start..i].iter().collect();
            if i < chars.len() && chars[i] == '"' {
                i += 1;
            }
            let phrase_tokens = extract_word_tokens(&inner);
            if !phrase_tokens.is_empty() {
                clauses.push(format!("\"{}\"", phrase_tokens.join(" ")));
            }
        } else {
            let start = i;
            while i < chars.len() && chars[i] != '"' {
                i += 1;
            }
            let segment: String = chars[start..i].iter().collect();
            for tok in extract_word_tokens(&segment) {
                clauses.push(format!("\"{tok}\""));
            }
        }
    }

    if clauses.is_empty() {
        None
    } else {
        Some(clauses.join(" "))
    }
}

fn extract_word_tokens(segment: &str) -> Vec<String> {
    segment
        .split(|c: char| !c.is_alphanumeric() && c != '_')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string)
        .collect()
}

/// Detect deterministic Indonesian & English task/request/deadline/commitment markers.
pub fn detect_action_signals(body: &str, is_from_me: bool) -> Vec<&'static str> {
    let lower = body.to_ascii_lowercase();
    let mut signals = Vec::new();

    const SHARED_SIGNALS: &[(&str, &str)] = &[
        ("tolong", "request:tolong"),
        ("bantu", "request:bantu"),
        ("minta", "request:minta"),
        ("mohon", "request:mohon"),
        ("please", "request:please"),
        ("pls", "request:pls"),
        ("asap", "urgency:asap"),
        ("urgent", "urgency:urgent"),
        ("segera", "urgency:segera"),
        ("penting", "urgency:penting"),
        ("jangan lupa", "reminder:jangan_lupa"),
        ("reminder", "reminder:reminder"),
        ("ingetin", "reminder:ingetin"),
        ("follow up", "task:follow_up"),
        ("followup", "task:followup"),
        ("revisi", "task:revisi"),
        ("kirim", "task:kirim"),
        ("transfer", "finance:transfer"),
        ("bayar", "finance:bayar"),
        ("invoice", "finance:invoice"),
        ("tagihan", "finance:tagihan"),
        ("approve", "approval:approve"),
        ("konfirmasi", "approval:konfirmasi"),
        ("confirm", "approval:confirm"),
        ("meeting", "schedule:meeting"),
        ("jadwal", "schedule:jadwal"),
        ("deadline", "deadline:deadline"),
        ("besok", "time:besok"),
        ("lusa", "time:lusa"),
        ("hari ini", "time:hari_ini"),
        ("malam ini", "time:malam_ini"),
        ("minggu ini", "time:minggu_ini"),
        ("todo", "task:todo"),
        ("to-do", "task:to-do"),
    ];

    for &(needle, label) in SHARED_SIGNALS {
        if contains_keyword(&lower, needle) {
            signals.push(label);
        }
    }

    if is_from_me {
        const SELF_COMMITMENTS: &[(&str, &str)] = &[
            ("nanti gw", "commitment:nanti_gw"),
            ("nanti gue", "commitment:nanti_gue"),
            ("ntar gw", "commitment:ntar_gw"),
            ("ntar gue", "commitment:ntar_gue"),
            ("gw cek", "commitment:gw_cek"),
            ("gue cek", "commitment:gue_cek"),
            ("saya cek", "commitment:saya_cek"),
            ("gw kirim", "commitment:gw_kirim"),
            ("gue kirim", "commitment:gue_kirim"),
            ("saya kirim", "commitment:saya_kirim"),
            ("janji", "commitment:janji"),
            ("bentar", "commitment:bentar"),
            ("sebentar", "commitment:sebentar"),
            ("otw", "commitment:otw"),
            ("insyaallah", "commitment:insyaallah"),
            ("i'll", "commitment:ill"),
            ("let me", "commitment:let_me"),
        ];
        for &(needle, label) in SELF_COMMITMENTS {
            if contains_keyword(&lower, needle) {
                signals.push(label);
            }
        }
    } else {
        if contains_keyword(&lower, "cek") || contains_keyword(&lower, "check") {
            signals.push("request:check");
        }
        if lower.contains('?') {
            signals.push("question_mark");
        }
    }

    signals
}

fn contains_keyword(haystack: &str, needle: &str) -> bool {
    let mut start = 0usize;
    while let Some(pos) = haystack[start..].find(needle) {
        let abs = start + pos;
        let end = abs + needle.len();
        let left_ok = abs == 0
            || !haystack[..abs]
                .chars()
                .next_back()
                .is_some_and(char::is_alphanumeric);
        let right_ok = end == haystack.len()
            || !haystack[end..]
                .chars()
                .next()
                .is_some_and(char::is_alphanumeric);
        if left_ok && right_ok {
            return true;
        }
        start = haystack[abs..]
            .chars()
            .next()
            .map_or(haystack.len(), |c| abs + c.len_utf8());
    }
    false
}

/// Format Unix seconds into an RFC3339 UTC timestamp string.
pub fn format_ts_iso(ts_secs: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(ts_secs, 0)
        .map(|dt| dt.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
        .unwrap_or_else(|| ts_secs.to_string())
}

// --- Query parameter and response structs ---

struct RawChatRow {
    jid: String,
    name: String,
    is_group: bool,
    is_archived: bool,
    is_muted_until: i64,
    is_pinned: bool,
    marked_unread: bool,
    unread_count: i64,
    last_message_ts: i64,
    last_from_me_ts: i64,
    last_from_other_ts: i64,
    last_read_ts: i64,
    last_body: Option<String>,
    last_sender_name: Option<String>,
    last_sender_jid: Option<String>,
    last_is_from_me: bool,
}

#[derive(Debug, Clone)]
pub struct SearchParams {
    pub query: String,
    pub chat_jid: Option<String>,
    pub sender_query: Option<String>,
    pub from_me: Option<bool>,
    pub msg_type: Option<String>,
    pub after_ts: Option<i64>,
    pub before_ts: Option<i64>,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone)]
pub struct ListMessagesParams {
    pub chat_jid: Option<String>,
    pub sender_query: Option<String>,
    pub from_me: Option<bool>,
    pub after_ts: Option<i64>,
    pub before_ts: Option<i64>,
    pub ascending: bool,
    pub limit: usize,
    pub offset: usize,
}

#[derive(Debug, Clone, Serialize)]
pub struct SyncStatus {
    pub archive_exists: bool,
    pub connection_status: String,
    pub status_updated_at: Option<i64>,
    pub own_jid: Option<String>,
    pub own_lid: Option<String>,
    pub last_connected_at: Option<i64>,
    pub last_history_sync_at: Option<i64>,
    pub last_error: Option<String>,
    pub total_messages: i64,
    pub total_chats: i64,
    pub total_contacts: i64,
    pub newest_message_ts: Option<i64>,
    pub newest_message_iso: Option<String>,
}

impl SyncStatus {
    pub fn empty_uninitialized() -> Self {
        Self {
            archive_exists: false,
            connection_status: "not_initialized".to_string(),
            status_updated_at: None,
            own_jid: None,
            own_lid: None,
            last_connected_at: None,
            last_history_sync_at: None,
            last_error: Some(
                "Archive database does not exist yet. Run 'mcp-whatsapp-rs pair' then start the daemon."
                    .to_string(),
            ),
            total_messages: 0,
            total_chats: 0,
            total_contacts: 0,
            newest_message_ts: None,
            newest_message_iso: None,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct ChatSummary {
    pub jid: String,
    pub name: String,
    pub is_group: bool,
    pub is_archived: bool,
    pub is_muted: bool,
    pub is_pinned: bool,
    pub marked_unread: bool,
    pub unread_count: i64,
    pub unreplied: bool,
    pub last_message_ts: i64,
    pub last_message_iso: Option<String>,
    pub last_from_me_ts: i64,
    pub last_from_other_ts: i64,
    pub last_read_ts: i64,
    pub last_message_preview: Option<String>,
    pub last_sender: Option<String>,
    pub last_is_from_me: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct MessageEntry {
    pub id: String,
    pub chat_jid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub chat_name: Option<String>,
    pub sender_jid: String,
    pub sender_name: String,
    pub is_from_me: bool,
    pub is_group: bool,
    pub timestamp: i64,
    pub timestamp_iso: String,
    pub msg_type: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quoted_snippet: Option<String>,
    pub mentions_owner: bool,
    pub is_edited: bool,
    pub is_revoked: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct UnrepliedChat {
    pub chat_jid: String,
    pub chat_name: String,
    pub is_group: bool,
    pub mentions_or_replies_owner: bool,
    pub pending_incoming_count: i64,
    pub last_incoming_ts: i64,
    pub last_incoming_iso: String,
    pub last_from_me_ts: i64,
    pub latest_messages: Vec<MessageEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct RecapChat {
    pub chat_jid: String,
    pub chat_name: String,
    pub is_group: bool,
    pub unreplied: bool,
    pub incoming_count: usize,
    pub outgoing_count: usize,
    pub mentions_owner_count: usize,
    pub last_ts: i64,
    pub last_iso: String,
    pub participants: Vec<String>,
    pub omitted_older_messages: usize,
    pub recent_messages: Vec<MessageEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct DailyRecap {
    pub since_ts: i64,
    pub since_iso: String,
    pub until_ts: i64,
    pub until_iso: String,
    pub total_chats: usize,
    pub total_messages: usize,
    pub unreplied_chats: usize,
    pub chats: Vec<RecapChat>,
}

#[derive(Debug, Clone, Serialize)]
pub struct MentionItem {
    pub id: String,
    pub chat_jid: String,
    pub chat_name: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub timestamp: i64,
    pub timestamp_iso: String,
    pub msg_type: String,
    pub body: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quoted_snippet: Option<String>,
    pub replied_after: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct MessageContextResult {
    pub chat_jid: String,
    pub target_message_id: String,
    pub before: Vec<MessageEntry>,
    pub target: Option<MessageEntry>,
    pub after: Vec<MessageEntry>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ContactEntry {
    pub jid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub phone: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub push_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub full_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub business_name: Option<String>,
}

#[derive(Debug, Clone, Serialize)]
pub struct ActionCandidate {
    pub id: String,
    pub chat_jid: String,
    pub chat_name: String,
    pub sender_jid: String,
    pub sender_name: String,
    pub direction: &'static str,
    pub is_group: bool,
    pub timestamp: i64,
    pub timestamp_iso: String,
    pub replied_after: bool,
    pub matched_signals: Vec<&'static str>,
    pub body: String,
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    fn sample_msg(
        id: &str,
        chat_jid: &str,
        sender_jid: &str,
        sender_name: Option<&str>,
        is_from_me: bool,
        timestamp: i64,
        body: &str,
    ) -> NormalizedMessage {
        NormalizedMessage {
            id: id.to_string(),
            chat_jid: chat_jid.to_string(),
            sender_jid: sender_jid.to_string(),
            sender_alt_jid: None,
            sender_name: sender_name.map(ToString::to_string),
            is_from_me,
            is_group: chat_jid.ends_with("@g.us"),
            timestamp,
            msg_type: "text".to_string(),
            body: body.to_string(),
            media_mime: None,
            media_filename: None,
            quoted_msg_id: None,
            quoted_sender: None,
            quoted_snippet: None,
            mentions: Vec::new(),
            is_forwarded: false,
            is_edited: false,
            is_revoked: false,
        }
    }

    #[test]
    fn fts5_sanitizer_handles_punctuation_and_operators_safely() {
        assert_eq!(sanitize_fts5_query("   ??? ***   "), None);
        assert_eq!(
            sanitize_fts5_query("cek invoice #123? user@domain.com"),
            Some("\"cek\" \"invoice\" \"123\" \"user\" \"domain\" \"com\"".to_string())
        );
        assert_eq!(
            sanitize_fts5_query("\"follow up\" OR NOT foo-bar"),
            Some("\"follow up\" \"OR\" \"NOT\" \"foo\" \"bar\"".to_string())
        );
        assert_eq!(
            sanitize_fts5_query("\"unclosed phrase"),
            Some("\"unclosed phrase\"".to_string())
        );
    }

    #[test]
    fn archive_dedup_edit_revoke_fts_and_readonly_work() {
        let dir = TempDir::new().unwrap();
        let db_path = dir.path().join("archive.db");
        let mut writer = ArchiveWriter::open(&db_path).unwrap();
        writer
            .set_sync_state("own_jid", "628000000@s.whatsapp.net")
            .unwrap();
        writer.set_sync_state("own_lid", "111222333@lid").unwrap();

        let m1 = sample_msg(
            "M1",
            "628111@s.whatsapp.net",
            "628111@s.whatsapp.net",
            Some("Client Andi"),
            false,
            1_765_000_100,
            "Tolong kirim invoice bulan Desember ya?",
        );
        // Duplicate of M1 must be ignored cleanly.
        assert_eq!(writer.upsert_messages_batch(&[m1.clone(), m1]).unwrap(), 1);

        let m2 = sample_msg(
            "M2",
            "628111@s.whatsapp.net",
            "628000000@s.whatsapp.net",
            None,
            true,
            1_765_000_200,
            "Siap nanti gw cek dan kirim malam ini",
        );
        let m3 = sample_msg(
            "M3",
            "628222@s.whatsapp.net",
            "628222@s.whatsapp.net",
            Some("Vendor Sinta"),
            false,
            1_765_000_300,
            "Bantu approve PO #99 asap",
        );
        // Reaction should NOT mark a chat as awaiting reply if owner sent last real msg.
        let mut m4 = sample_msg(
            "M4",
            "628111@s.whatsapp.net",
            "628111@s.whatsapp.net",
            Some("Client Andi"),
            false,
            1_765_000_400,
            "[Reaction: 👍 on M2]",
        );
        m4.msg_type = "reaction".to_string();
        m4.quoted_msg_id = Some("M2".to_string());

        // Group chat with an older mention of owner among 8 incoming messages.
        let mut grp_mention = sample_msg(
            "GM1",
            "120363001@g.us",
            "628333@s.whatsapp.net",
            Some("Raka"),
            false,
            1_765_000_350,
            "@owner jangan lupa meeting jam 4",
        );
        grp_mention.mentions = vec!["111222333@lid".to_string()];

        let mut batch = vec![m2, m3, m4, grp_mention];
        for i in 2..=8 {
            batch.push(sample_msg(
                &format!("GM{i}"),
                "120363001@g.us",
                "628444@s.whatsapp.net",
                Some("Dina"),
                false,
                1_765_000_350 + i,
                &format!("Chatting biasa {i}"),
            ));
        }
        writer.upsert_messages_batch(&batch).unwrap();
        writer
            .update_chat_subject("120363001@g.us", "Tim Ops SAIF", 1_765_000_360)
            .unwrap();

        // Edit and revoke behavior with FTS5 sync.
        writer
            .apply_edit(
                "628222@s.whatsapp.net",
                "M3",
                "Bantu approve PO #100 urgent",
            )
            .unwrap();
        let temp_msg = sample_msg(
            "M_DEL",
            "628222@s.whatsapp.net",
            "628222@s.whatsapp.net",
            Some("Vendor Sinta"),
            false,
            1_765_000_310,
            "rahasia sementara",
        );
        writer.upsert_messages_batch(&[temp_msg]).unwrap();
        writer
            .apply_revoke("628222@s.whatsapp.net", "M_DEL")
            .unwrap();

        let reader = ArchiveReader::open_readonly(&db_path).unwrap();
        let filter = ChatFilter::default();

        // FTS5 search finds edited content with special chars and omits revoked text.
        let hits = reader
            .search_messages(
                &filter,
                &SearchParams {
                    query: "PO #100? urgent".to_string(),
                    chat_jid: None,
                    sender_query: None,
                    from_me: None,
                    msg_type: None,
                    after_ts: None,
                    before_ts: None,
                    limit: 10,
                    offset: 0,
                },
            )
            .unwrap();
        assert_eq!(hits.len(), 1);
        assert!(hits[0].is_edited);
        assert!(hits[0].body.contains("PO #100 urgent"));

        let revoked_hits = reader
            .search_messages(
                &filter,
                &SearchParams {
                    query: "rahasia sementara".to_string(),
                    chat_jid: None,
                    sender_query: None,
                    from_me: None,
                    msg_type: None,
                    after_ts: None,
                    before_ts: None,
                    limit: 10,
                    offset: 0,
                },
            )
            .unwrap();
        assert!(revoked_hits.is_empty());

        // Unreplied: 628111 (only reaction after M2) is NOT unreplied; 628222 & mentioned group ARE unreplied!
        let unreplied = reader
            .list_unreplied(&filter, 1_765_000_000, false, false, 20)
            .unwrap();
        let jids: Vec<&str> = unreplied.iter().map(|u| u.chat_jid.as_str()).collect();
        assert!(jids.contains(&"628222@s.whatsapp.net"));
        assert!(jids.contains(&"120363001@g.us"));
        assert!(!jids.contains(&"628111@s.whatsapp.net"));
        // Mentioned group sorts first.
        assert_eq!(unreplied[0].chat_jid, "120363001@g.us");
        assert!(unreplied[0].mentions_or_replies_owner);

        // Action candidates include both outgoing commitment M2 and incoming requests M3 / GM1.
        let actions = reader
            .get_action_candidates(&filter, 1_765_000_000, None, false, 20)
            .unwrap();
        let action_ids: Vec<&str> = actions.iter().map(|a| a.id.as_str()).collect();
        assert!(action_ids.contains(&"M2"));
        assert!(action_ids.contains(&"M3"));
        assert!(action_ids.contains(&"GM1"));

        // Mentions list detects GM1.
        let mentions = reader
            .list_mentions(&filter, 1_765_000_000, true, 20)
            .unwrap();
        assert_eq!(mentions.len(), 1);
        assert_eq!(mentions[0].id, "GM1");

        // Daily recap summarizes all 3 active chats.
        let recap = reader
            .daily_recap(&filter, 1_765_000_000, 1_765_001_000, false, 10, 5)
            .unwrap();
        assert_eq!(recap.total_chats, 3);
        assert!(recap.total_messages >= 12);

        // Read-only connection rejects mutation attempts.
        assert!(
            reader.conn.execute("DELETE FROM messages", []).is_err(),
            "read-only archive reader must forbid SQL mutations"
        );
    }
}
