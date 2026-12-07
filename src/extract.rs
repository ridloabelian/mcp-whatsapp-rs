use crate::config::jid_user_part;
use crate::fencing::{SNIPPET_MAX_CHARS, truncate_utf8};
use whatsapp_rust::wacore::proto_helpers::MessageExt;
use whatsapp_rust::wacore::types::events::InboundMessage;
use whatsapp_rust::wacore::types::message::EditAttribute;
use whatsapp_rust::waproto::whatsapp as wa;

/// Normalized message ready for insertion into `archive.db`.
#[derive(Debug, Clone)]
pub struct NormalizedMessage {
    pub id: String,
    pub chat_jid: String,
    pub sender_jid: String,
    pub sender_alt_jid: Option<String>,
    pub sender_name: Option<String>,
    pub is_from_me: bool,
    pub is_group: bool,
    pub timestamp: i64,
    pub msg_type: String,
    pub body: String,
    pub media_mime: Option<String>,
    pub media_filename: Option<String>,
    pub quoted_msg_id: Option<String>,
    pub quoted_sender: Option<String>,
    pub quoted_snippet: Option<String>,
    pub mentions: Vec<String>,
    pub is_forwarded: bool,
    pub is_edited: bool,
    pub is_revoked: bool,
}

/// Chat metadata derived from HistorySync conversation headers.
#[derive(Debug, Clone)]
pub struct ChatMetaUpdate {
    pub jid: String,
    pub name: Option<String>,
    pub is_group: bool,
    pub is_archived: Option<bool>,
    pub is_muted_until: Option<i64>,
    pub is_pinned: Option<bool>,
    pub marked_unread: Option<bool>,
    pub unread_count: Option<i64>,
}

/// Outcome of inspecting a live incoming message.
#[derive(Debug, Clone)]
pub enum ExtractedAction {
    Message(Box<NormalizedMessage>),
    Edit {
        chat_jid: String,
        target_id: String,
        new_body: String,
    },
    Revoke {
        chat_jid: String,
        target_id: String,
    },
    Skip,
}

/// Returns true if a chat JID belongs to Status broadcasts or Newsletters and is disabled.
pub fn should_skip_jid(jid: &str, include_status: bool, include_newsletters: bool) -> bool {
    let lower = jid.to_ascii_lowercase();
    if !include_status && (lower == "status@broadcast" || lower.ends_with("@broadcast")) {
        return true;
    }
    if !include_newsletters && lower.ends_with("@newsletter") {
        return true;
    }
    false
}

/// Extract a live `InboundMessage` into an archive action without triggering any network calls.
pub fn extract_live_message(
    inbound: &InboundMessage,
    include_status: bool,
    include_newsletters: bool,
) -> ExtractedAction {
    let chat_jid = inbound.info.source.chat.to_non_ad_string();
    if !include_status && inbound.info.is_status_stanza {
        return ExtractedAction::Skip;
    }
    if should_skip_jid(&chat_jid, include_status, include_newsletters) {
        return ExtractedAction::Skip;
    }

    let base = inbound.message.get_base_message();

    // Handle protocol control messages (edits, revokes, history sync notifications, etc.).
    if let Some(proto) = base.protocol_message.as_option() {
        return extract_protocol_action(proto, &chat_jid);
    }

    if matches!(
        inbound.info.edit,
        EditAttribute::SenderRevoke | EditAttribute::AdminRevoke
    ) {
        return ExtractedAction::Revoke {
            chat_jid,
            target_id: inbound.info.id.to_string(),
        };
    }

    let Some(payload) = extract_payload(base) else {
        return ExtractedAction::Skip;
    };

    let ctx_info = inbound.message.context_info();
    let (quoted_msg_id, quoted_sender, quoted_snippet, mentions) = extract_context_fields(ctx_info);

    let sender_jid = if inbound.info.source.is_from_me || inbound.info.source.is_group {
        inbound.info.source.sender.to_non_ad_string()
    } else {
        // In 1:1 incoming chats, sender is the peer; fallback to chat_jid if empty.
        let s = inbound.info.source.sender.to_non_ad_string();
        if s.is_empty() { chat_jid.clone() } else { s }
    };

    let sender_alt_jid = inbound
        .info
        .source
        .sender_alt
        .as_ref()
        .map(|j| j.to_non_ad_string());

    let push_name = inbound.info.push_name.trim();
    let sender_name = if !push_name.is_empty() && !inbound.info.source.is_from_me {
        Some(push_name.to_string())
    } else {
        inbound
            .info
            .verified_name
            .as_ref()
            .and_then(|v| v.name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(ToString::to_string)
    };

    let is_edited = matches!(
        inbound.info.edit,
        EditAttribute::MessageEdit | EditAttribute::AdminEdit
    );

    ExtractedAction::Message(Box::new(NormalizedMessage {
        id: inbound.info.id.to_string(),
        chat_jid,
        sender_jid,
        sender_alt_jid,
        sender_name,
        is_from_me: inbound.info.source.is_from_me,
        is_group: inbound.info.source.is_group,
        timestamp: inbound.info.timestamp.as_secs(),
        msg_type: payload.msg_type,
        body: payload.body,
        media_mime: payload.media_mime,
        media_filename: payload.media_filename,
        quoted_msg_id,
        quoted_sender,
        quoted_snippet,
        mentions,
        is_forwarded: inbound.message.is_forwarded(),
        is_edited,
        is_revoked: false,
    }))
}

/// Extract a conversation and its messages from a `HistorySync` payload.
pub fn extract_history_conversation(
    conv: &wa::Conversation,
    include_status: bool,
    include_newsletters: bool,
) -> (Option<ChatMetaUpdate>, Vec<NormalizedMessage>) {
    let raw_chat_jid = conv.id.trim();
    if raw_chat_jid.is_empty() || should_skip_jid(raw_chat_jid, include_status, include_newsletters)
    {
        return (None, Vec::new());
    }
    let chat_jid = normalize_jid_string(raw_chat_jid);
    let is_group = chat_jid.ends_with("@g.us");

    let chat_name = conv
        .name
        .as_deref()
        .or(conv.display_name.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);

    let meta = ChatMetaUpdate {
        jid: chat_jid.clone(),
        name: chat_name,
        is_group,
        is_archived: conv.archived,
        is_muted_until: conv.mute_end_time.map(|v| v as i64),
        is_pinned: conv.pinned.map(|v| v > 0),
        marked_unread: conv.marked_as_unread,
        unread_count: conv.unread_count.map(i64::from),
    };

    let mut messages = Vec::new();
    for hmsg in &conv.messages {
        let Some(web_msg) = hmsg.message.as_option() else {
            continue;
        };
        let Some(msg_id) = web_msg
            .key
            .id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            continue;
        };
        let Some(raw_msg) = web_msg.message.as_option() else {
            continue;
        };
        let base = raw_msg.get_base_message();
        // Skip protocol control messages during history backfill.
        if base.protocol_message.is_set() {
            continue;
        }
        let Some(payload) = extract_payload(base) else {
            continue;
        };

        let is_from_me = web_msg.key.from_me.unwrap_or(false);
        let raw_sender = web_msg
            .participant
            .as_deref()
            .or(web_msg.key.participant.as_deref())
            .filter(|s| !s.trim().is_empty())
            .unwrap_or(if is_from_me { "me" } else { raw_chat_jid });
        let sender_jid = if raw_sender == "me" {
            "me".to_string()
        } else {
            normalize_jid_string(raw_sender)
        };

        let push_name = web_msg
            .push_name
            .as_deref()
            .or(web_msg.verified_biz_name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty() && !is_from_me)
            .map(ToString::to_string);

        let timestamp = web_msg
            .message_timestamp
            .or(conv.conversation_timestamp)
            .map(|t| t as i64)
            .unwrap_or(0);

        let ctx_info = raw_msg.context_info();
        let (quoted_msg_id, quoted_sender, quoted_snippet, mentions) =
            extract_context_fields(ctx_info);

        messages.push(NormalizedMessage {
            id: msg_id.to_string(),
            chat_jid: chat_jid.clone(),
            sender_jid,
            sender_alt_jid: None,
            sender_name: push_name,
            is_from_me,
            is_group,
            timestamp,
            msg_type: payload.msg_type,
            body: payload.body,
            media_mime: payload.media_mime,
            media_filename: payload.media_filename,
            quoted_msg_id,
            quoted_sender,
            quoted_snippet,
            mentions,
            is_forwarded: raw_msg.is_forwarded(),
            is_edited: false,
            is_revoked: false,
        });
    }

    (Some(meta), messages)
}

fn extract_protocol_action(
    proto: &wa::message::ProtocolMessage,
    fallback_chat_jid: &str,
) -> ExtractedAction {
    use wa::message::protocol_message::Type;

    let chat_jid = proto
        .key
        .as_option()
        .and_then(|k| k.remote_jid.as_deref())
        .map(normalize_jid_string)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| fallback_chat_jid.to_string());

    let Some(target_id) = proto
        .key
        .as_option()
        .and_then(|k| k.id.as_deref())
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return ExtractedAction::Skip;
    };

    match proto.r#type {
        Some(Type::REVOKE) => ExtractedAction::Revoke {
            chat_jid,
            target_id: target_id.to_string(),
        },
        Some(Type::MESSAGE_EDIT) => {
            let new_body = proto
                .edited_message
                .as_option()
                .and_then(|m| extract_payload(m.get_base_message()))
                .map(|p| p.body)
                .filter(|b| !b.is_empty());
            match new_body {
                Some(body) => ExtractedAction::Edit {
                    chat_jid,
                    target_id: target_id.to_string(),
                    new_body: body,
                },
                None => ExtractedAction::Skip,
            }
        }
        _ => ExtractedAction::Skip,
    }
}

struct ExtractedPayload {
    msg_type: String,
    body: String,
    media_mime: Option<String>,
    media_filename: Option<String>,
}

fn extract_payload(base: &wa::Message) -> Option<ExtractedPayload> {
    if let Some(text) = base.text_content() {
        let trimmed = text.trim();
        if !trimmed.is_empty() {
            return Some(ExtractedPayload {
                msg_type: "text".to_string(),
                body: trimmed.to_string(),
                media_mime: None,
                media_filename: None,
            });
        }
    }

    if let Some(img) = base.image_message.as_option() {
        return Some(media_with_caption(
            "image",
            "[Image]",
            img.caption.as_deref(),
            img.mimetype.clone(),
            None,
        ));
    }

    if let Some(vid) = base.video_message.as_option() {
        return Some(media_with_caption(
            "video",
            "[Video]",
            vid.caption.as_deref(),
            vid.mimetype.clone(),
            None,
        ));
    }

    if let Some(ptv) = base.ptv_message.as_option() {
        return Some(media_with_caption(
            "video_note",
            "[Video note]",
            ptv.caption.as_deref(),
            ptv.mimetype.clone(),
            None,
        ));
    }

    if let Some(aud) = base.audio_message.as_option() {
        let is_ptt = aud.ptt.unwrap_or(false);
        let secs = aud.seconds.unwrap_or(0);
        let label = if is_ptt {
            if secs > 0 {
                format!("[Voice note {secs}s]")
            } else {
                "[Voice note]".to_string()
            }
        } else if secs > 0 {
            format!("[Audio {secs}s]")
        } else {
            "[Audio]".to_string()
        };
        return Some(ExtractedPayload {
            msg_type: if is_ptt { "ptt" } else { "audio" }.to_string(),
            body: label,
            media_mime: aud.mimetype.clone(),
            media_filename: None,
        });
    }

    if let Some(doc) = base.document_message.as_option() {
        let fname = doc
            .file_name
            .as_deref()
            .or(doc.title.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let tag = match fname {
            Some(name) => format!("[Document: {name}]"),
            None => "[Document]".to_string(),
        };
        return Some(media_with_caption(
            "document",
            &tag,
            doc.caption.as_deref(),
            doc.mimetype.clone(),
            fname.map(ToString::to_string),
        ));
    }

    if let Some(stk) = base.sticker_message.as_option() {
        return Some(ExtractedPayload {
            msg_type: "sticker".to_string(),
            body: "[Sticker]".to_string(),
            media_mime: stk.mimetype.clone(),
            media_filename: None,
        });
    }

    if let Some(react) = base.reaction_message.as_option() {
        let emoji = react.text.as_deref().unwrap_or("").trim();
        let target = react
            .key
            .as_option()
            .and_then(|k| k.id.as_deref())
            .unwrap_or("");
        let body = if emoji.is_empty() {
            format!("[Reaction removed on {target}]")
        } else if target.is_empty() {
            format!("[Reaction: {emoji}]")
        } else {
            format!("[Reaction: {emoji} on {target}]")
        };
        return Some(ExtractedPayload {
            msg_type: "reaction".to_string(),
            body,
            media_mime: None,
            media_filename: None,
        });
    }

    if let Some(poll) = base
        .poll_creation_message
        .as_option()
        .or(base.poll_creation_message_v2.as_option())
        .or(base.poll_creation_message_v3.as_option())
    {
        let title = poll.name.as_deref().unwrap_or("Poll").trim();
        let opts: Vec<&str> = poll
            .options
            .iter()
            .filter_map(|o| o.option_name.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        let body = if opts.is_empty() {
            format!("[Poll: {title}]")
        } else {
            format!("[Poll: {title} | Options: {}]", opts.join(", "))
        };
        return Some(ExtractedPayload {
            msg_type: "poll".to_string(),
            body,
            media_mime: None,
            media_filename: None,
        });
    }

    if let Some(loc) = base.location_message.as_option() {
        let name = loc
            .name
            .as_deref()
            .or(loc.address.as_deref())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Shared location");
        let coords = match (loc.degrees_latitude, loc.degrees_longitude) {
            (Some(lat), Some(lon)) => format!(" ({lat:.5}, {lon:.5})"),
            _ => String::new(),
        };
        return Some(ExtractedPayload {
            msg_type: "location".to_string(),
            body: format!("[Location: {name}{coords}]"),
            media_mime: None,
            media_filename: None,
        });
    }

    if let Some(live) = base.live_location_message.as_option() {
        let coords = match (live.degrees_latitude, live.degrees_longitude) {
            (Some(lat), Some(lon)) => format!(" ({lat:.5}, {lon:.5})"),
            _ => String::new(),
        };
        return Some(ExtractedPayload {
            msg_type: "location".to_string(),
            body: format!("[Live location{coords}]"),
            media_mime: None,
            media_filename: None,
        });
    }

    if let Some(contact) = base.contact_message.as_option() {
        let name = contact
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Contact card");
        return Some(ExtractedPayload {
            msg_type: "contact".to_string(),
            body: format!("[Contact: {name}]"),
            media_mime: None,
            media_filename: None,
        });
    }

    if let Some(contacts) = base.contacts_array_message.as_option() {
        let name = contacts
            .display_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("Contacts");
        return Some(ExtractedPayload {
            msg_type: "contact".to_string(),
            body: format!("[Contacts: {name} ({})]", contacts.contacts.len()),
            media_mime: None,
            media_filename: None,
        });
    }

    if let Some(evt) = base.event_message.as_option() {
        let title = evt.name.as_deref().unwrap_or("Event").trim();
        return Some(ExtractedPayload {
            msg_type: "event".to_string(),
            body: format!("[Event: {title}]"),
            media_mime: None,
            media_filename: None,
        });
    }

    if base.sender_key_distribution_message.is_set() {
        return None;
    }

    None
}

fn media_with_caption(
    msg_type: &str,
    tag: &str,
    caption: Option<&str>,
    media_mime: Option<String>,
    media_filename: Option<String>,
) -> ExtractedPayload {
    let body = match caption.map(str::trim).filter(|s| !s.is_empty()) {
        Some(cap) => format!("{tag} {cap}"),
        None => tag.to_string(),
    };
    ExtractedPayload {
        msg_type: msg_type.to_string(),
        body,
        media_mime,
        media_filename,
    }
}

fn extract_context_fields(
    ctx: Option<&wa::ContextInfo>,
) -> (Option<String>, Option<String>, Option<String>, Vec<String>) {
    let Some(c) = ctx else {
        return (None, None, None, Vec::new());
    };
    let quoted_id = c
        .stanza_id
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToString::to_string);
    let quoted_sender = c
        .participant
        .as_deref()
        .map(normalize_jid_string)
        .filter(|s| !s.is_empty());
    let quoted_snippet = c
        .quoted_message
        .as_option()
        .and_then(|qm| extract_payload(qm.get_base_message()))
        .map(|p| truncate_utf8(&p.body, SNIPPET_MAX_CHARS).0);
    let mentions: Vec<String> = c
        .mentioned_jid
        .iter()
        .map(|m| normalize_jid_string(m))
        .filter(|m| !m.is_empty())
        .collect();
    (quoted_id, quoted_sender, quoted_snippet, mentions)
}

/// Normalize a raw JID string by stripping `:device` suffix while preserving domain.
pub fn normalize_jid_string(raw: &str) -> String {
    let trimmed = raw.trim();
    if let Some((left, domain)) = trimmed.split_once('@') {
        let user = left.split(':').next().unwrap_or(left);
        format!("{user}@{}", domain.to_ascii_lowercase())
    } else {
        trimmed.to_string()
    }
}

/// Check if a list of mentioned JIDs (or quoted sender) matches any of our own identifiers.
pub fn matches_owner_identity(
    candidate: &str,
    own_jid: Option<&str>,
    own_lid: Option<&str>,
) -> bool {
    let cand_norm = normalize_jid_string(candidate);
    let cand_user = jid_user_part(&cand_norm);
    [own_jid, own_lid].into_iter().flatten().any(|own| {
        let own_norm = normalize_jid_string(own);
        cand_norm.eq_ignore_ascii_case(&own_norm)
            || (!cand_user.is_empty() && cand_user == jid_user_part(&own_norm))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use whatsapp_rust::Timestamp;
    use whatsapp_rust::wacore::types::message::{MessageInfo, MessageSource};
    use whatsapp_rust::wacore_binary::Jid;
    use whatsapp_rust::waproto::protobuf::MessageField;

    fn dummy_inbound(chat: &str, sender: &str, from_me: bool, msg: wa::Message) -> InboundMessage {
        let chat_jid: Jid = chat.parse().unwrap();
        let sender_jid: Jid = sender.parse().unwrap();
        let is_group = chat.ends_with("@g.us");
        let info = MessageInfo {
            id: "MSG123".into(),
            timestamp: Timestamp::from_secs(1_765_000_000).unwrap(),
            push_name: "Budi".into(),
            source: MessageSource {
                chat: chat_jid,
                sender: sender_jid,
                is_from_me: from_me,
                is_group,
                ..Default::default()
            },
            ..Default::default()
        };
        InboundMessage::builder()
            .message(std::sync::Arc::new(msg))
            .info(std::sync::Arc::new(info))
            .build()
    }

    #[test]
    fn extracts_text_audio_and_document_messages() {
        let mut text_msg = wa::Message::default();
        text_msg.conversation = Some("Tolong cek invoice besok ya".to_string());
        match extract_live_message(
            &dummy_inbound(
                "628111@s.whatsapp.net",
                "628111@s.whatsapp.net",
                false,
                text_msg,
            ),
            false,
            false,
        ) {
            ExtractedAction::Message(m) => {
                assert_eq!(m.msg_type, "text");
                assert_eq!(m.body, "Tolong cek invoice besok ya");
                assert_eq!(m.sender_name.as_deref(), Some("Budi"));
            }
            other => panic!("unexpected action: {other:?}"),
        }

        let mut audio_msg = wa::Message::default();
        let mut audio = wa::message::AudioMessage::default();
        audio.ptt = Some(true);
        audio.seconds = Some(42);
        audio_msg.audio_message = MessageField::some(audio);
        match extract_live_message(
            &dummy_inbound(
                "628111@s.whatsapp.net",
                "628111@s.whatsapp.net",
                false,
                audio_msg,
            ),
            false,
            false,
        ) {
            ExtractedAction::Message(m) => {
                assert_eq!(m.msg_type, "ptt");
                assert_eq!(m.body, "[Voice note 42s]");
            }
            other => panic!("unexpected action: {other:?}"),
        }

        let mut doc_msg = wa::Message::default();
        let mut doc = wa::message::DocumentMessage::default();
        doc.file_name = Some("proposal.pdf".to_string());
        doc.caption = Some("Mohon review".to_string());
        doc_msg.document_message = MessageField::some(doc);
        match extract_live_message(
            &dummy_inbound("120363001@g.us", "628222@s.whatsapp.net", false, doc_msg),
            false,
            false,
        ) {
            ExtractedAction::Message(m) => {
                assert_eq!(m.msg_type, "document");
                assert_eq!(m.body, "[Document: proposal.pdf] Mohon review");
                assert_eq!(m.media_filename.as_deref(), Some("proposal.pdf"));
            }
            other => panic!("unexpected action: {other:?}"),
        }
    }

    #[test]
    fn extracts_protocol_edit_and_revoke_and_skips_status() {
        let mut edit_inner = wa::Message::default();
        edit_inner.conversation = Some("Revisi jam 3 sore".to_string());
        let mut proto_edit = wa::message::ProtocolMessage::default();
        proto_edit.r#type = Some(wa::message::protocol_message::Type::MESSAGE_EDIT);
        let mut key = wa::MessageKey::default();
        key.id = Some("ORIG1".to_string());
        proto_edit.key = MessageField::some(key);
        proto_edit.edited_message = MessageField::some(edit_inner);
        let mut msg = wa::Message::default();
        msg.protocol_message = MessageField::some(proto_edit);

        match extract_live_message(
            &dummy_inbound("628111@s.whatsapp.net", "628111@s.whatsapp.net", false, msg),
            false,
            false,
        ) {
            ExtractedAction::Edit {
                chat_jid,
                target_id,
                new_body,
            } => {
                assert_eq!(chat_jid, "628111@s.whatsapp.net");
                assert_eq!(target_id, "ORIG1");
                assert_eq!(new_body, "Revisi jam 3 sore");
            }
            other => panic!("expected Edit, got {other:?}"),
        }

        let mut status_msg = wa::Message::default();
        status_msg.conversation = Some("Promo hari ini".to_string());
        assert!(matches!(
            extract_live_message(
                &dummy_inbound(
                    "status@broadcast",
                    "628111@s.whatsapp.net",
                    false,
                    status_msg
                ),
                false,
                false,
            ),
            ExtractedAction::Skip
        ));
    }

    #[test]
    fn owner_identity_matches_both_pn_and_lid() {
        assert!(matches_owner_identity(
            "628123456:4@s.whatsapp.net",
            Some("628123456@s.whatsapp.net"),
            Some("99887766@lid")
        ));
        assert!(matches_owner_identity(
            "99887766@lid",
            Some("628123456@s.whatsapp.net"),
            Some("99887766@lid")
        ));
        assert!(!matches_owner_identity(
            "628999000@s.whatsapp.net",
            Some("628123456@s.whatsapp.net"),
            Some("99887766@lid")
        ));
    }
}
