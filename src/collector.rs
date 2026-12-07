use crate::config::{AppConfig, CollectorLock, ensure_private_dir, harden_sqlite_files};
use crate::db::ArchiveWriter;
use crate::extract::{
    ExtractedAction, NormalizedMessage, extract_history_conversation, extract_live_message,
    normalize_jid_string,
};
use anyhow::{Context, Result};
use qrcode::QrCode;
use qrcode::render::unicode::Dense1x2;
use std::sync::{
    Arc, Mutex,
    atomic::{AtomicBool, Ordering},
};
use std::time::Duration;
use tokio::sync::Notify;
use tracing::{error, info, warn};
use whatsapp_rust::PresencePolicy;
use whatsapp_rust::pair_code::PairCodeOptions;
use whatsapp_rust::prelude::*;
use whatsapp_rust::wacore::history_sync::HistorySyncStream;
use whatsapp_rust::wacore::stanza::groups::GroupNotificationAction;
use whatsapp_rust::wacore::types::presence::ReceiptType;

/// Operational mode for the WhatsApp Multi-Device collector.
#[derive(Debug, Clone)]
pub enum CollectorMode {
    Pair {
        phone: Option<String>,
        custom_code: Option<String>,
    },
    Daemon,
}

/// Outcome returned by `run_collector`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CollectorExit {
    Clean,
    Unpaired,
}

/// Run the strict silent-reader WhatsApp collector (`pair` or `daemon`).
pub async fn run_collector(config: AppConfig, mode: CollectorMode) -> Result<CollectorExit> {
    ensure_private_dir(&config.data_dir)?;
    let _lock = CollectorLock::acquire(&config.lock_file_path())?;

    let archive_path = config.archive_db_path();
    let writer = Arc::new(Mutex::new(ArchiveWriter::open(&archive_path)?));

    let session_path = config.session_db_path();
    let session_url = session_path.to_string_lossy().to_string();
    let store = SqliteStore::open(&session_url)
        .await
        .with_context(|| format!("Failed to open session DB at {}", session_path.display()))?;
    harden_sqlite_files(&session_path);

    let devices = store.database().list_devices().await?;
    let is_paired = devices.iter().any(|d| d.linked);

    if matches!(mode, CollectorMode::Daemon) && !is_paired {
        let msg =
            "No paired WhatsApp device found. Run 'mcp-whatsapp-rs pair' interactively first.";
        error!("{msg}");
        if let Ok(w) = writer.lock() {
            let _ = w.set_sync_state("status", "unpaired");
            let _ = w.set_sync_state("last_error", msg);
        }
        return Ok(CollectorExit::Unpaired);
    }

    if let Some(dev) = devices.iter().find(|d| d.linked)
        && let Ok(w) = writer.lock()
    {
        if let Some(ref pn) = dev.pn {
            let _ = w.set_sync_state("own_jid", &pn.to_non_ad_string());
        }
        if let Some(ref lid) = dev.lid {
            let _ = w.set_sync_state("own_lid", &lid.to_non_ad_string());
        }
    }

    let is_pair_mode = matches!(mode, CollectorMode::Pair { .. });
    let pair_completed = Arc::new(AtomicBool::new(false));
    let unpaired_abort = Arc::new(AtomicBool::new(false));
    let shutdown_notify = Arc::new(Notify::new());
    let activity_notify = Arc::new(Notify::new());

    // Enforce silent-reader mode: PresencePolicy::Manual prevents automatic `available` stanzas.
    let mut builder = Bot::builder()
        .with_backend(store)
        .with_presence_policy(PresencePolicy::Manual);

    if let CollectorMode::Pair {
        phone: Some(phone),
        custom_code,
    } = &mode
    {
        builder = builder.with_pair_code(PairCodeOptions {
            phone_number: phone.clone(),
            custom_code: custom_code.clone(),
            ..Default::default()
        });
    }

    let writer_ev = Arc::clone(&writer);
    let pair_completed_ev = Arc::clone(&pair_completed);
    let unpaired_abort_ev = Arc::clone(&unpaired_abort);
    let shutdown_ev = Arc::clone(&shutdown_notify);
    let activity_ev = Arc::clone(&activity_notify);
    let include_status = config.include_status;
    let include_newsletters = config.include_newsletters;

    builder = builder.on_event(move |event, _client| {
        let writer = Arc::clone(&writer_ev);
        let pair_completed = Arc::clone(&pair_completed_ev);
        let unpaired_abort = Arc::clone(&unpaired_abort_ev);
        let shutdown = Arc::clone(&shutdown_ev);
        let activity = Arc::clone(&activity_ev);
        async move {
            handle_event(
                event,
                writer,
                is_pair_mode,
                include_status,
                include_newsletters,
                pair_completed,
                unpaired_abort,
                shutdown,
                activity,
            )
            .await;
        }
    });

    let bot = builder
        .build()
        .await
        .context("Failed to build WhatsApp bot")?;
    let mut handle = bot.spawn();

    // In `pair` mode, wait for pairing + initial sync idle grace window (20s after last sync/msg).
    let pair_idle_task = if is_pair_mode {
        let pair_completed_wait = Arc::clone(&pair_completed);
        let activity_wait = Arc::clone(&activity_notify);
        let shutdown_wait = Arc::clone(&shutdown_notify);
        Some(tokio::spawn(async move {
            while !pair_completed_wait.load(Ordering::Acquire) {
                activity_wait.notified().await;
            }
            loop {
                tokio::select! {
                    _ = activity_wait.notified() => {}
                    _ = tokio::time::sleep(Duration::from_secs(20)) => {
                        eprintln!("\nInitial sync idle for 20s; finishing pairing session cleanly.");
                        eprintln!("Next step: systemctl --user enable --now mcp-whatsapp-rs.service");
                        shutdown_wait.notify_one();
                        break;
                    }
                }
            }
        }))
    } else {
        None
    };

    tokio::select! {
        reason = &mut handle => {
            info!("WhatsApp bot run loop exited: {reason:?}");
        }
        _ = whatsapp_rust::shutdown_signal() => {
            info!("Shutdown signal received; flushing archive and closing WhatsApp socket...");
            let report = handle.shutdown().await;
            info!("WhatsApp shutdown complete: {report:?}");
        }
        _ = shutdown_notify.notified() => {
            info!("Internal collector shutdown triggered; closing WhatsApp socket...");
            let report = handle.shutdown().await;
            info!("WhatsApp shutdown complete: {report:?}");
        }
    }

    if let Some(t) = pair_idle_task {
        t.abort();
    }

    if let Ok(w) = writer.lock() {
        if !unpaired_abort.load(Ordering::Acquire) {
            let _ = w.set_sync_state("status", "stopped");
        }
        let _ = w.checkpoint_wal();
    }
    harden_sqlite_files(&session_path);
    harden_sqlite_files(&archive_path);

    if unpaired_abort.load(Ordering::Acquire) {
        Ok(CollectorExit::Unpaired)
    } else {
        Ok(CollectorExit::Clean)
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_event(
    event: Arc<Event>,
    writer: Arc<Mutex<ArchiveWriter>>,
    is_pair_mode: bool,
    include_status: bool,
    include_newsletters: bool,
    pair_completed: Arc<AtomicBool>,
    unpaired_abort: Arc<AtomicBool>,
    shutdown: Arc<Notify>,
    activity: Arc<Notify>,
) {
    match &*event {
        Event::PairingQrCode(qr) => {
            if is_pair_mode {
                render_qr_to_stderr(&qr.code, qr.timeout);
            } else {
                let msg = "Device session is unpaired (server requested QR). Run 'mcp-whatsapp-rs pair' first.";
                error!("{msg}");
                if let Ok(w) = writer.lock() {
                    let _ = w.set_sync_state("status", "unpaired");
                    let _ = w.set_sync_state("last_error", msg);
                }
                unpaired_abort.store(true, Ordering::Release);
                shutdown.notify_one();
            }
        }
        Event::PairingCode(pc) => {
            eprintln!("\n========================================");
            eprintln!("PAIRING CODE (valid {}s):", pc.timeout.as_secs());
            eprintln!("WhatsApp > Linked Devices > Link a Device > Link with phone number");
            eprintln!("\n    >>> {} <<<\n", pc.code);
            eprintln!("========================================\n");
        }
        Event::PairingCodeError(err) => {
            error!("Pairing code error: {err:?}");
        }
        Event::PairSuccess(ps) => {
            let own_jid = ps.id.to_non_ad_string();
            let own_lid = ps.lid.to_non_ad_string();
            info!("Paired successfully as {own_jid} (lid: {own_lid})");
            if let Ok(w) = writer.lock() {
                let _ = w.set_sync_state("own_jid", &own_jid);
                let _ = w.set_sync_state("own_lid", &own_lid);
                let _ = w.set_sync_state("status", "paired");
                let _ = w.set_sync_state("last_error", "");
            }
            if is_pair_mode {
                eprintln!("\nPaired successfully ({own_jid})!");
                eprintln!(
                    "Waiting for initial chat history sync (press Ctrl+C anytime to exit early)..."
                );
                pair_completed.store(true, Ordering::Release);
                activity.notify_waiters();
            }
        }
        Event::Connected(_) => {
            let now = chrono::Utc::now().timestamp().to_string();
            info!("Connected to WhatsApp (silent-reader manual presence active)");
            if let Ok(w) = writer.lock() {
                let _ = w.set_sync_state("status", "connected");
                let _ = w.set_sync_state("last_connected_at", &now);
                let _ = w.set_sync_state("last_error", "");
            }
            activity.notify_waiters();
        }
        Event::Disconnected(d) => {
            warn!("Disconnected from WhatsApp: {:?}", d.reason);
            if let Ok(w) = writer.lock() {
                let _ = w.set_sync_state("status", "disconnected");
            }
        }
        Event::LoggedOut(info_out) => {
            let msg = format!(
                "Logged out by WhatsApp ({:?}); re-run 'mcp-whatsapp-rs pair'.",
                info_out.reason
            );
            error!("{msg}");
            if let Ok(w) = writer.lock() {
                let _ = w.set_sync_state("status", "logged_out");
                let _ = w.set_sync_state("last_error", &msg);
            }
            unpaired_abort.store(true, Ordering::Release);
            shutdown.notify_one();
        }
        Event::ClientOutdated(_) => {
            let msg =
                "WhatsApp returned 405 Client Outdated; update whatsapp-rust crate and rebuild.";
            error!("{msg}");
            if let Ok(w) = writer.lock() {
                let _ = w.set_sync_state("status", "client_outdated");
                let _ = w.set_sync_state("last_error", msg);
            }
            shutdown.notify_one();
        }
        Event::Messages(batch) => {
            let mut to_insert: Vec<NormalizedMessage> = Vec::new();
            let mut edits: Vec<(String, String, String)> = Vec::new();
            let mut revokes: Vec<(String, String)> = Vec::new();

            for inbound in batch.iter() {
                match extract_live_message(inbound, include_status, include_newsletters) {
                    ExtractedAction::Message(m) => to_insert.push(*m),
                    ExtractedAction::Edit {
                        chat_jid,
                        target_id,
                        new_body,
                    } => edits.push((chat_jid, target_id, new_body)),
                    ExtractedAction::Revoke {
                        chat_jid,
                        target_id,
                    } => revokes.push((chat_jid, target_id)),
                    ExtractedAction::Skip => {}
                }
            }

            if !to_insert.is_empty() || !edits.is_empty() || !revokes.is_empty() {
                let writer_cl = Arc::clone(&writer);
                let res = tokio::task::spawn_blocking(move || -> Result<()> {
                    let mut guard = writer_cl
                        .lock()
                        .map_err(|_| anyhow::anyhow!("archive writer lock poisoned"))?;
                    guard.upsert_messages_batch(&to_insert)?;
                    for (chat_jid, target_id, new_body) in edits {
                        let _ = guard.apply_edit(&chat_jid, &target_id, &new_body)?;
                    }
                    for (chat_jid, target_id) in revokes {
                        let _ = guard.apply_revoke(&chat_jid, &target_id)?;
                    }
                    Ok(())
                })
                .await;
                if let Err(e) = res {
                    error!("spawn_blocking error persisting messages: {e}");
                } else if let Ok(Err(e)) = res {
                    error!("SQLite error persisting messages: {e}");
                }
                activity.notify_waiters();
            }
        }
        Event::HistorySync(lazy) => {
            let compressed = lazy.compressed_bytes().clone();
            let decompressed_size = lazy.decompressed_size() as u64;
            let sync_type = lazy.sync_type();
            let progress = lazy.progress();
            let writer_cl = Arc::clone(&writer);

            let res = tokio::task::spawn_blocking(move || -> Result<(usize, usize)> {
                let mut stream = HistorySyncStream::new(&compressed, decompressed_size);
                let mut conv_count = 0usize;
                let mut msg_count = 0usize;

                while let Some(conv) = stream.next_conversation()? {
                    let (meta, msgs) =
                        extract_history_conversation(&conv, include_status, include_newsletters);
                    if meta.is_some() || !msgs.is_empty() {
                        let mut guard = writer_cl
                            .lock()
                            .map_err(|_| anyhow::anyhow!("archive writer lock poisoned"))?;
                        msg_count +=
                            guard.upsert_history_conversation(meta.as_ref(), &msgs, &[])?;
                        conv_count += 1;
                    }
                }

                if let Ok(remainder) = stream.remainder() {
                    let pushnames: Vec<(String, String)> = remainder
                        .pushnames
                        .into_iter()
                        .filter_map(|p| {
                            let id = p.id?;
                            let name = p.pushname?;
                            (!id.trim().is_empty() && !name.trim().is_empty()).then_some((id, name))
                        })
                        .collect();
                    if !pushnames.is_empty()
                        && let Ok(mut guard) = writer_cl.lock()
                    {
                        let _ = guard.upsert_history_conversation(None, &[], &pushnames);
                    }
                }

                if let Ok(guard) = writer_cl.lock() {
                    let now = chrono::Utc::now().timestamp().to_string();
                    let _ = guard.set_sync_state("last_history_sync_at", &now);
                }

                Ok((conv_count, msg_count))
            })
            .await;

            match res {
                Ok(Ok((convs, msgs))) => {
                    info!(
                        "HistorySync (type={sync_type}, progress={progress:?}) archived {msgs} messages across {convs} chats"
                    );
                }
                Ok(Err(e)) => error!("HistorySync decode/archive error: {e}"),
                Err(e) => error!("HistorySync spawn_blocking join error: {e}"),
            }
            activity.notify_waiters();
        }
        Event::MarkChatAsReadUpdate(upd) => {
            let chat_jid = upd.jid.to_non_ad_string();
            let ts = upd.timestamp.as_secs();
            let read_flag = upd.action.read.unwrap_or(false);
            let marked_unread = !read_flag;
            let last_read = if read_flag { Some(ts) } else { None };
            if let Ok(w) = writer.lock() {
                let _ = w.update_chat_flags(
                    &chat_jid,
                    None,
                    None,
                    None,
                    Some(marked_unread),
                    last_read,
                );
            }
        }
        Event::Receipt(r) => {
            if matches!(r.r#type, ReceiptType::ReadSelf) {
                let chat_jid = r.source.chat.to_non_ad_string();
                let ts = r.timestamp.as_secs();
                if let Ok(w) = writer.lock() {
                    let _ = w.update_chat_flags(&chat_jid, None, None, None, Some(false), Some(ts));
                }
            }
        }
        Event::ContactUpdate(cu) => {
            let jid = cu.jid.to_non_ad_string();
            let lid = cu.action.lid_jid.as_deref().map(normalize_jid_string);
            let phone_jid = cu.action.pn_jid.as_deref().map(normalize_jid_string);
            let phone = phone_jid
                .as_deref()
                .map(crate::config::jid_user_part)
                .map(ToString::to_string);
            let full_name = cu
                .action
                .full_name
                .as_deref()
                .or(cu.action.first_name.as_deref());
            if let Ok(w) = writer.lock() {
                let _ =
                    w.upsert_contact_info(&jid, lid.as_deref(), phone.as_deref(), full_name, None);
            }
        }
        Event::GroupUpdate(gu) => {
            if let GroupNotificationAction::Subject { subject, .. } = &*gu.action {
                let group_jid = gu.group_jid.to_non_ad_string();
                let ts = gu.timestamp.as_secs();
                if let Ok(w) = writer.lock() {
                    let _ = w.update_chat_subject(&group_jid, subject, ts);
                }
            }
        }
        Event::ArchiveUpdate(au) => {
            let chat_jid = au.jid.to_non_ad_string();
            if let Ok(w) = writer.lock() {
                let _ = w.update_chat_flags(&chat_jid, au.action.archived, None, None, None, None);
            }
        }
        Event::MuteUpdate(mu) => {
            let chat_jid = mu.jid.to_non_ad_string();
            let muted_until = match (mu.action.muted, mu.action.mute_end_timestamp) {
                (Some(false), _) => Some(0),
                (Some(true), Some(ts)) => Some(ts),
                (Some(true), None) => Some(i64::MAX),
                _ => None,
            };
            if let Ok(w) = writer.lock() {
                let _ = w.update_chat_flags(&chat_jid, None, muted_until, None, None, None);
            }
        }
        Event::PinUpdate(pu) => {
            let chat_jid = pu.jid.to_non_ad_string();
            if let Ok(w) = writer.lock() {
                let _ = w.update_chat_flags(&chat_jid, None, None, pu.action.pinned, None, None);
            }
        }
        _ => {}
    }
}

fn render_qr_to_stderr(code: &str, timeout: Duration) {
    eprintln!("\n========================================");
    eprintln!(
        "Scan this QR code with WhatsApp > Linked Devices > Link a Device (valid {}s):",
        timeout.as_secs()
    );
    match QrCode::new(code.as_bytes()) {
        Ok(qr) => {
            let rendered = qr.render::<Dense1x2>().quiet_zone(true).build();
            eprintln!("\n{rendered}\n");
        }
        Err(e) => {
            eprintln!("Failed to render QR code ({e}); raw payload: {code}");
        }
    }
    eprintln!("========================================\n");
}
