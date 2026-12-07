<p align="center">
  <img src="./docs/banner.png" alt="mcp-whatsapp-rs — Read-Only Silent-Reader WhatsApp Collector & MCP Server in Rust" width="100%" />
</p>

# mcp-whatsapp-rs

[![CI](https://github.com/ridloabelian/mcp-whatsapp-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/ridloabelian/mcp-whatsapp-rs/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](./LICENSE)
[![Rust 1.95+](https://img.shields.io/badge/Rust-1.95%2B-ea580c.svg?logo=rust&logoColor=white)](https://www.rust-lang.org/)
[![MCP: 10 Read-Only Tools](https://img.shields.io/badge/MCP-10_Read--Only_Tools-0284c7.svg)](#10-read-only-mcp-tools)
[![Silent Reader](https://img.shields.io/badge/Write_Surface-Zero-25d366.svg)](#silent-reader--security-guarantees)

Single-binary, **100% read-only silent-reader** WhatsApp collector daemon and **Model Context Protocol (MCP)** server written in Rust (`whatsapp-rust` + `rmcp` + `rusqlite` WAL/FTS5).

Built specifically for **24/7 passive message archiving & personal recap/triage** without ever sending messages, changing read receipts (blue ticks), or announcing `available` presence to WhatsApp servers.

---

## Architecture

<p align="center">
  <img src="./docs/architecture.png" alt="mcp-whatsapp-rs Split-Process Silent-Reader Architecture" width="100%" />
</p>

Why split **`daemon`** and **`mcp`** inside one binary?
1. **No single-session lock conflict:** Multiple AI sessions (Antigravity, Claude, Codex, CLI) can query `archive.db` concurrently via WAL mode while a single `daemon` maintains the WhatsApp socket.
2. **Continuous capture:** Messages arriving while your MCP client is closed are still archived 24/7.
3. **Zero write surface:** The MCP server process never opens `session.db`, never touches the network, and exposes zero write/send/react/mark-read tools.

---

## Silent-Reader & Security Guarantees

- **Manual Presence Only (`PresencePolicy::Manual`):** Never emits automatic `<presence type="available">` stanzas on connect, preventing online-status leaks and preventing WhatsApp from suppressing push notifications on your primary phone.
- **No Read Receipts / No Outbound Calls:** Never calls `send_message`, `mark_read`, `react`, or typing indicators.
- **Prompt-Injection Fencing:** Every tool response includes a `_security_notice` banner, escapes `<untrusted_wa_data>` / `</untrusted_wa_data>` breakout tags inside chat text, wraps untrusted strings in `<untrusted_wa_data>...</untrusted_wa_data>`, and enforces UTF-8-safe character & 60 KB response caps.
- **Private Storage Permissions:** Data directory defaults to `$XDG_DATA_HOME/mcp-whatsapp-rs` (`~/.local/share/mcp-whatsapp-rs`) with `0700` directory and `0600` SQLite permissions + exclusive `daemon.lock`.

---

## Quickstart

### 1. Build & Install

```bash
cargo build --release
install -m 0755 target/release/mcp-whatsapp-rs ~/.local/bin/mcp-whatsapp-rs
```

### 2. Pair Once (QR Scan or Phone Pair Code)

```bash
# Scan QR in terminal (WhatsApp > Linked Devices > Link a Device):
~/.local/bin/mcp-whatsapp-rs pair

# Or pair using an 8-char code without scanning QR:
~/.local/bin/mcp-whatsapp-rs pair --phone 6281234567890
```

After pairing succeeds, wait ~20 seconds (or press `Ctrl+C` once initial history sync finishes), then start the 24/7 background daemon.

### 3. Run 24/7 via `systemd --user`

```bash
mkdir -p ~/.config/systemd/user
cp deploy/mcp-whatsapp-rs.service ~/.config/systemd/user/mcp-whatsapp-rs.service
systemctl --user daemon-reload
systemctl --user enable --now mcp-whatsapp-rs.service
journalctl --user -u mcp-whatsapp-rs.service -f
```

*(Note: `daemon` exits immediately with code `2` if `session.db` is not paired yet, and `RestartPreventExitStatus=2` prevents systemd restart loops.)*

### 4. Register in MCP Client (`stdio`)

```json
{
  "mcpServers": {
    "whatsapp": {
      "command": "/home/ridlo/.local/bin/mcp-whatsapp-rs",
      "args": ["mcp"]
    }
  }
}
```

### 5. Local CLI Inspection

```bash
mcp-whatsapp-rs status
mcp-whatsapp-rs recap --hours 24
mcp-whatsapp-rs recap --hours 48 --only-unreplied
```

---

## 10 Read-Only MCP Tools

| Tool | Purpose |
|---|---|
| `get_sync_status` | Daemon connection state, own JID/LID, last sync time, archived counts |
| `list_chats` | Recent/pinned chats with unreplied flags and fenced previews |
| `list_unreplied` | Chats awaiting your reply (DMs + groups mentioning/replying to you by default) |
| `daily_recap` | Grouped recap of activity across chats in any window with participants & recent messages |
| `list_mentions` | Group/thread messages `@mentioning` your JID/LID or quoting your message + `replied_after` |
| `search_messages` | FTS5 BM25 full-text search with automatic punctuation/operator sanitization |
| `list_messages` | Chronological or newest-first message listing filtered by chat, sender, direction, and time |
| `get_message_context` | Messages immediately before and after a specific message ID |
| `search_contacts` | Search contacts and named chats by name, phone, LID, or JID |
| `get_action_candidates` | High-recall detector for requests, deadlines, invoices, questions, and your own commitments (`nanti gw cek`, `tolong`, `deadline`) |

---

## Optional Environment Filters

- `MCP_WHATSAPP_DATA_DIR`: Override data directory (`~/.local/share/mcp-whatsapp-rs`).
- `MCP_WHATSAPP_CHAT_ALLOWLIST`: Comma-separated JIDs or phone numbers to expose via read tools.
- `MCP_WHATSAPP_CHAT_DENYLIST`: Comma-separated JIDs or phone numbers to hide from read tools (denylist overrides allowlist).
- `MCP_WHATSAPP_INCLUDE_STATUS=1`: Archive `status@broadcast` items (disabled by default).
- `MCP_WHATSAPP_INCLUDE_NEWSLETTERS=1`: Archive `@newsletter` channels (disabled by default).

---

## License

MIT — see [LICENSE](./LICENSE).
