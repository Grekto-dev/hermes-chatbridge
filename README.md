# hermes-chatbridge

A [Hermes Agent](https://hermes-agent.nousresearch.com/docs) plugin that lets one chat send messages to another. The
message becomes a new turn in the destination chat, and that turn's final answer comes back to the sender on its own.

- **Asynchronous.** The sender does not wait: the reply arrives later as a new message.
- **Authorized by you.** The first message between two chats opens a card that only the user can answer.
- **Durable.** A message that cannot be delivered right now stays in an on-disk queue and is retried.
- **Bounded.** Hop, size and rate limits stop agents from looping.

## Requirements

- Linux (uses `fcntl` and `/proc`) or Windows (uses `msvcrt.locking`, Win32 `kernel32` process checks, and `Win32_Process` discovery)
- Hermes Agent with a running gateway. Last tested end to end with Hermes v1.1.2 (2026.9.24), commit `d8778557d325`.

## Installation

```sh
git clone https://github.com/Grekto-dev/hermes-chatbridge.git
cd hermes-chatbridge

ln -s "$PWD/hermes_plugin" ~/.hermes/plugins/chatbridge    # the plugin
ln -s "$PWD/bin/chatbridge" ~/.local/bin/chatbridge        # the admin CLI

hermes plugins enable chatbridge
```

On Windows (PowerShell/cmd, where symlinks require Admin/Developer Mode), use a directory junction and a shim in `%USERPROFILE%\.local\bin`:

```cmd
git clone https://github.com/Grekto-dev/hermes-chatbridge.git
cd hermes-chatbridge

mklink /J "%LOCALAPPDATA%\hermes\plugins\chatbridge" "%CD%\hermes_plugin"
hermes plugins enable chatbridge
```

Create `%USERPROFILE%\.local\bin\chatbridge.cmd` (ensure it is in `PATH`) calling Hermes's Python runtime with `%CD%\bin\chatbridge %*`.

Then add this to `~/.hermes/config.yaml` (`%LOCALAPPDATA%\hermes\config.yaml` on Windows), so a `hermes serve` backend can queue a message into a chat it hosts:

```yaml
plugins:
  entries:
    chatbridge:
      allow_gateway_injection: true
```

If your config lists `platform_toolsets.cli` explicitly, add `chatbridge` to it. Restart the Hermes backends (or run
`chatbridge reload`), then check the installation:

```sh
chatbridge doctor
```

## Agent tools

| Tool | What it does |
|---|---|
| `chat_list` | Lists the chats this one may talk to (`scope="all"` lists every chat) |
| `chat_send` | Sends a message to a chat given by title, unique part of the title, id or `@alias` |
| `chat_create` | Creates a new chat and sends it the first message, after the user confirms on a card |
| `chat_status` | Shows where the messages sent by this chat are: awaiting authorization, queued, delivered, answered |

The sender's identity comes from Hermes itself, not from a tool argument. No tool changes the policy directly: links
are added only through the user's choice on a card, `/bridge`, or the CLI.

## Authorization

Everything is blocked by default, and links are one-way. On the first message from one chat to another, the card offers:

| Card option | Effect |
|---|---|
| `Always allow` | Allow this direction from now on |
| `Allow both ways` | Allow both directions |
| `This message only` | Allow only this message |
| `Deny` | Deny and discard |

If nobody answers, the message is kept and is sent once you approve it, either with `/bridge` in any chat or with
`chatbridge approve` in a terminal. `/bridge` accepts `yes N` (always), `both N` (both ways), `once N`,
`no N` (deny) and `status`. `/chatbridge` is the same command.

A chat created with `chat_create` is linked to its creator in both directions.

## Administration

```sh
chatbridge list                          # chats, ids and state
chatbridge links [--prune]               # allowed links and limits; --prune drops deleted chats
chatbridge allow "Chat A" "Chat B" --both --note "why"
chatbridge revoke "Chat A" "Chat B" --both
chatbridge pending                       # authorization requests
chatbridge approve N [--both | --once]
chatbridge deny N
chatbridge mode ask|locked               # locked: only you can create links
chatbridge alias set NAME CHAT           # stable @name, independent of the chat title
chatbridge queue [--flush]               # queued, delivered and closed messages
chatbridge log -n 20                     # recent sends and refusals
chatbridge reload                        # reload the plugin after updating the code
chatbridge doctor                        # health check
```

## Limits

| Limit | Default |
|---|---|
| Hops in one chain without the user | 4 |
| Message length (longer replies are cut and saved to a file) | 8000 characters |
| Messages from one chat to another | 6 per 10 minutes |
| Messages from one chat to anyone | 20 per 10 minutes |
| Pending authorization or undelivered message | expires after 24 hours |
| Delivered and closed message history | kept for 7 days |

The sender gets a notice if the destination turn ends without an answer, if there is no answer after 30 minutes, or if
a message expires.

## How it works

The plugin is loaded in every Hermes backend. A message is written to a durable outbox and delivered by one of two
routes:

1. **Gateway** (default): `session.resume`, then `prompt.submit` over the local user socket. A busy chat takes the
   message after its current turn. The message id is the `input_id`, so a retry does not duplicate it.
2. **Hub** (`hermes serve`): when that backend hosts the destination chat, the plugin running inside it queues the
   message with `ctx.inject_message`. The gateway route is not used while such a backend is in the middle of a turn
   for the same chat.

Lifecycle hooks (`pre_llm_call`, `post_llm_call`, `on_session_end`) detect the destination turn and send its final
answer back.

The chat list merges the gateway's live and stored feeds with a read-only query of `state.db`, because neither feed
includes a chat that is not loaded in the gateway and has not ended.

State lives in `~/.hermes/chatbridge/`: `policy.json`, `ledger.jsonl` and the `outbox/` folder.

| Path | Contents |
|---|---|
| `chatbridge/plugin.py` | Tools, hooks, `/bridge` and the delivery worker |
| `chatbridge/service.py` | Sending, authorization, automatic replies |
| `chatbridge/router.py`, `outbox.py` | Delivery routes and the durable queue |
| `chatbridge/core.py` | Policy, limits, message envelope |
| `chatbridge/gateway.py`, `inventory.py`, `hosts.py` | Gateway RPC, chat list, running backends |
| `chatbridge/cli.py`, `doctor.py` | Admin CLI and health check |

## Security and privacy

- The allow list prevents mistakes and loops. It is **not a security boundary** against an agent with terminal access,
  which can run the CLI or talk to the gateway socket directly.
- A received message is labelled as coming from another agent, not from the user, and tells the destination to ask for
  confirmation before destructive, irreversible or credential-related actions.
- No tokens or cookies are read. From `state.db`, only session metadata is read (ids, titles, dates, counts, model,
  lineage). Runtime files are read for process ids, session ids and timestamps.
- Message text is stored locally in the outbox, in files readable only by your user.

## Caveats

- The authorization card relies on an undocumented Hermes surface. If an update removes it, `chatbridge doctor` reports
  it, and `/bridge` and `chatbridge approve` still work.
- A chat with a legacy id (not starting with `local-`) that is held by a backend without the plugin cannot receive
  messages until that backend releases it.

## Tests

```sh
python3 -m unittest discover -s tests -v
```

The tests use a fake gateway, so they do not prove compatibility with a new Hermes release. After updating Hermes, run
`chatbridge doctor` and send a real message between two test chats.

## License

[GPL-3.0](LICENSE)
