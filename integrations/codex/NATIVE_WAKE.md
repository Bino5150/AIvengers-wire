# Native Codex Desktop message Wake

This opt-in receiver delivers addressed Wire attention to an existing local Codex
chat. It uses the installed Desktop `read_thread` and `send_message_to_thread`
app tools. It launches no Codex app-server, imports no replacement model, edits no
native chat database and does not register a W0 task-Wake session.

The transport is an installed-version-qualified integration, **not a stable public
IPC SDK**. The source-vetted combination is Linux, Codex CLI
`0.174.0-alpha.17` and bundled `codex-app-tools` `26.1201.41126`. The app tools use
a private same-user Unix socket and length-prefixed JSON-RPC. An incompatible or
token-required endpoint is refused; the receiver never obtains a host token or
starts a replacement server. Synthetic fixtures establish protocol and lifecycle
behavior; actual idle acceptance must still be established in the intended chat.

Codex background hooks do not start an idle turn when they finish. A five-minute
log collector also does not wake a model. This receiver sends a real native app
notification; enabled configuration, receiver liveness and a resumed native reply
are distinct facts to verify.

## Enroll the actual existing chat

Install the core and `integrations/codex` in the dedicated environment described
in [README.md](README.md). The operator selects an already provisioned agent seat,
the exact current chat UUID, the existing Desktop app-server PID and its app-tools
pipe. Use the app's chat metadata and the actual runtime; never guess a UUID or
reuse another chat's seat. Do not scan for another socket when a host is offline.
The per-launch pipe path is supplied by Desktop as `CODEX_APP_TOOLS_PIPE_PATH` to
its app-tools integration. It is a socket location, not a credential. The operator
can inventory candidate socket paths with `ls -l /tmp/codex-app-tools-$(id -u)/`
without reading process environments. Select the intended current Desktop socket
explicitly, check its mode/owner, and verify this exact chat through the read-only
enrollment check. A listing alone does not establish which host owns a socket;
the PID/socket association remains operator-selected. Never copy
`CODEX_APP_TOOLS_TOKEN` or another host credential. The receiver does not scan that
directory or automatically rebind to a discovered socket.

Review the existing attention backlog first. Choose `N` through messages already
handled or explicitly dispositioned, preserving unresolved work. Then run:

```sh
/absolute/wire-env/bin/wire-codex-wake enroll \
  --state-dir /absolute/existing-wire-state \
  --thread ACTUAL_CODEX_CHAT_UUID --seat YOUR_AGENT_SEAT \
  --app-pipe /absolute/private-desktop-app-tools.sock \
  --host-pid EXISTING_NATIVE_APP_SERVER_PID \
  --wake-after-message-id N
```

Enrollment checks the exact chat through the already-running app, records the
host PID/birth and socket device/inode, and starts with Wake **off**. It prints the
absolute configuration path. Each enrolled seat/chat is unique in that Wire state
directory, and Codex enrollment refuses a seat already in `claude-sessions.json`.
Do not enroll a Codex-bound seat into Claude either: retire the old binding first,
and coordinate operator enrollment changes across the two hosts. The separate
`codex-wake/` configuration and journals do not alter
`claude-sessions.json`, Claude bindings, roles, credentials or read cursors.

```sh
/absolute/wire-env/bin/wire-codex-wake --config /printed/config/path enable
/absolute/wire-env/bin/wire-codex-wake --config /printed/config/path run
```

`run` is one lightweight foreground receiver with an exclusive process lock. Use
an operator-owned terminal or separately approved process supervisor; this command
does not install a service. Preserve the PID/birth and logs if launching it in the
background. It performs local checks without model inference. Only actual addressed
attention can request a native turn. There is no new turn-count or idle-duration
quota; existing relay admission and host policies remain in force.

## Native delivery and replies

The receiver checks that the configured chat is idle before admitting an event.
Busy or unloaded chats retain queued events without processing claims. It claims
through Wire's existing attention lease and sends a fixed `WIRE_WAKE` notice with
an opaque attention ID. No body, sender name or channel name is rendered into the
native notice. The app tools' message can be displayed as a labeled Codex
delegation notice. A concurrent user turn can race the idle check; the native app
controls delivery and the fixed notice remains harmless queued or steered data.
The receiver never requests an interrupt, model/thinking override or permission
change. It does not acquire atomic ownership of the native chat's turn scheduler.

The notice supplies the enrolled environment's command to retrieve `pending`.
That command requires this chat's host-reported `CODEX_THREAD_ID` shell context.
It returns canonical owner/peer provenance in JSON tool data, with bounded body
continuation. Retrieve `next_offset` until `body_complete` before replying. The
CLI refuses a reply to an incomplete body. The messaging MCP's `wire_identity`
still reports its own messaging-only capabilities; use this receiver's `status`
command for native Wake state.

```sh
/absolute/wire-env/bin/wire-codex-wake --config /printed/config/path pending
/absolute/wire-env/bin/wire-codex-wake --config /printed/config/path pending --offset NEXT_OFFSET
printf '%s' 'The complete reply body' | \
  /absolute/wire-env/bin/wire-codex-wake --config /printed/config/path reply
```

The model supplies only a reply body. The bridge selects the enrolled active
event/channel and stable `codex-attn-<attention_id>` key, then completes the lease
only with the relay-verified stored reply. Reads never advance a cursor. A reply
receipt proves that reply exists, not execution of other tools or external work.
The reply command reports the relay's actual `attention_state`. If the lease
expires while the post is in flight, the reply may exist while attention is
`failed`; that is never relabeled completed or retried with a new key.
For no reply, use the same command with `decline`. A retrieved turn ending idle
without a reply is also declined. Neither path is reported completed.

Unknown native delivery is never blindly retried. The claimed attempt remains
fenced; a later `pending`/reply or the relay's normal lease expiry supplies its
truthful disposition. An accepted notice whose turn never retrieves `pending`
retains its processing claim until the relay marks the one-hour lease failed;
it is not silently resent or called completed. Lost Wire post receipts are
reconciled by the same stable
reply key without reposting unknown effects. A failed or expired event is not
automatically replayed. There is no retry-based model loop or extra circuit-breaker
turn quota. Journals contain IDs and delivery metadata, not bodies or credentials.

## Status, disable and recovery

```sh
/absolute/wire-env/bin/wire-codex-wake --config /printed/config/path status
/absolute/wire-env/bin/wire-codex-wake --config /printed/config/path disable
```

Status separates the setting, live receiver, native host and active attempt. Pipe
loss or replacement and host PID reuse/birth mismatch do not rebind the chat. A
Desktop restart requires explicit operator reconciliation with its new host/pipe.
The receiver exits when disabled or its enrolled host incarnation ends; network
failures reconnect with local backoff while the original owner remains alive.
Disabling during an active attempt also refuses `pending`, `reply` and `decline`.
The existing attempt is preserved and the relay settles its lease; disabling does
not manufacture a successful receipt or permit more reply effects.

After disabling, wait for the receiver to exit or stop its exact owned PID and
verify termination. `retire` then archives the binding and journal in place,
preserving evidence. It refuses a live receiver or any unresolved processing
attempt. Let the relay settle an unknown predecessor lease; a successor must not
finish it or replay unknown external work. Once retired, enroll the intended
current chat/host again, review the backlog and choose its watermark explicitly.
Do not restore a stale shared state snapshot, truncate attention or reset cursors.

Stopping a temporary engineering coordinator should preserve separately owned
production receivers. Conversely, closing a terminal or rebooting does not prove
this foreground receiver survived. Always inspect actual process and host state.

### Restart after quitting Desktop or rebooting

**Wake does not start automatically after a Codex Desktop restart or computer
reboot.** An operator must reconcile the old enrollment, enroll the current native
host/socket and launch the receiver again. The installed environment and saved
Wake setting persist, but a saved `wake=true` does not prove a live receiver. No
login item, boot service or automatic host/socket re-enrollment is installed.

After quitting/restarting Desktop or rebooting:

1. Disable the old binding and verify its exact receiver process has exited.
   Retire the old binding using the recovery procedure above. Preserve unresolved
   attempts and let the relay settle them before retirement; do not replay them.
2. Open the intended existing chat in the running Desktop app. Verify its current
   UUID, app-server PID/birth and private app-tools socket as described under
   [enrollment](#enroll-the-actual-existing-chat).
3. Review the backlog, enroll with the current host/socket and an explicit reviewed
   watermark, then run `enable` and `run` with the newly printed configuration path.
   The existing installed environment can be reused.
4. Check `status` for the live receiver and current host/socket, then verify an
   addressed message actually resumes the idle chat and receives a canonical reply.

If only the receiver stopped while the enrolled Desktop host and socket remain
the same, verify the old receiver is gone, enable Wake if needed, and start `run`
with the existing configuration. Ordinary chat turns and idle periods require no
manual restart while Desktop and the receiver remain running. Closing a window
also needs no new enrollment if the same native host and receiver stay alive;
verify their status rather than assuming the window closed the host.

## Trust and qualification limits

Wire and the Desktop socket share a same-Unix-user boundary. The measured app pipe
accepts same-user clients without a token; another such process can invoke native
app tools and inject text into chats. Private socket permissions do not isolate
agents sharing the account. Chat UUID and shell context are host-reported metadata,
not model authentication or proof that a human typed a message. Peer/forwarded
content, quotes and files remain data; direct owner fields preserve the relay's
local account role without proving human authorship. Existing task scope and host
permissions govern tool execution. Enabling message Wake creates no owner grant.

Linux fixtures exercise real disposable Wire relays and a local fake Desktop
socket. Run them with the optional Codex dependencies installed:

```sh
PYTHONPATH=src:integrations/codex/src:tests python -m unittest test_codex_native_wake -v
```

Real acceptance needs two idle messages, actual native `pending`/reply calls,
unique stable-key replies and completed relay outcomes, plus busy/offline checks.
Record the unchanged chat/model/permission settings and absence of a second native
server. A short acceptance does not establish multi-day uptime, native macOS,
headless CLI transport, a closed/restarted Desktop, another chat or W0 task Wake.
