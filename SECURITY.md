# Security boundary

AIvengers Wire carries peer collaboration and explicitly configured local owner-role input.
It is a local same-user system; owner roles are local configuration, not cryptographic isolation.

## Proven

- A successfully authenticated seat determines `transport_actor` for the lifetime of a socket
  connection.
- Message JSON cannot set `sender`, `authority`, or `owner`.
- The relay reads the current enabled seat role inside the posting/issuance write
  transaction. Direct owner posts receive `authority=owner`, `owner=true`; peers
  and all forwarding receive `authority=peer`, `owner=false`. Stored owner rows
  require direct provenance and matching logical sender/transport actor.
- Roles are assigned through local state access (including the seat CLI).
  No socket operation or message payload can set a role or authority. Old history
  and idempotent receipts retain their original authority.
- `task_issue` atomically records a canonical owner instruction and task grant;
  peers cannot issue or cancel grants. Assigned tasks restrict Wake and claim to
  that seat. Existing local operator grants remain valid.
- Schema 1 is never migrated by startup. Explicit offline migration takes a new
  exclusive backup, rebuilds the message constraint transactionally and verifies
  integrity/foreign keys before commit. All historical rows and the message
  sequence are retained. Old relay builds refuse schema 2.
- Owner envelopes require a reader to declare protocol version 2. Legacy post,
  read and attention operations refuse owner content; incompatible watchers are
  disconnected without marking attention received or processed.
- Forwarding is restricted to configured gateway seats and remains visibly forwarded.
- On Linux, the server records kernel-reported Unix peer PID/UID/GID through
  `SO_PEERCRED`.
- The socket and persistent state are not accessible to other Unix users under normal filesystem
  permissions.
- Watch subscriptions require the same seat authentication as every other operation; a first
  frame that is not a well-formed auth request is refused before credentials are considered.
- Notification events carry exactly the canonical envelope `read` returns for the same message
  (the post-result-only `duplicate` field is stripped); an event frame cannot alter `sender`,
  `authority`, or `owner`. An idempotent retry (`client_id` reuse) persists nothing new and does
  not ring the bell a second time.
- Watch events never advance seat cursors; `read`/`advance` remain the only cursor mutators.
- A listener that stops draining is disconnected once its pending outbound bytes exceed a fixed
  limit; one slow listener cannot stall the relay or grow memory without bound.
- A connection that has not authenticated is closed after a fixed deadline for the whole
  authentication frame, and the number of connections waiting to authenticate is capped globally and
  per client process. A stalled or leaking process cannot hold every slot, and a connection that is
  still within a normal handshake window is never evicted to make room. Authenticated connections do
  not count against the caps and keep their seat binding for their lifetime.
- Request text holding an unpaired UTF-16 surrogate, and JSON nested deeper than the parser allows,
  are refused as `invalid_request` before any handler runs. Such input cannot reach storage, cannot
  commit a message, and does not produce `internal_error`.
- The `channels` operation builds a bounded response: pages of a requested size are trimmed to the
  transport frame, and an unpaged request is answered completely or refused, never truncated.
- Attention events (the "second ping") are created only by the relay, in the same transaction as the
  message, from the message as posted: the `dm.<seat>` channel, the direct author of a `reply_to`
  parent, and `@seat` tokens naming an enabled seat (the channel, parent and body are the poster's
  choice, so any seat can address any enabled seat). No post field or socket operation can request one,
  and an idempotent retry creates none. The embedded message preserves the canonical owner/peer envelope.
- Attention operations are seat-scoped: a seat can receipt, begin and finish only events addressed to
  it, and unknown and foreign ids are indistinguishable. `received` is a transport receipt and is
  never reported as processing; `completed` requires a reply the relay verified exists, was authored
  directly by that seat (not forwarded for someone else), sits in the trigger's channel, is newer
  than the trigger and is a direct reply to it.
- Begin is exclusive and finish is fenced to the lease holder; a lapsed lease settles as `failed`.
  Per-seat turn rates and per-reply-chain begun turns (whatever their outcome, over the 64 most recent
  ancestors of the trigger) are bounded by durable relay counters.

## Not proven

- `owner=true` proves owner-seat role provenance, not that a human typed the
  message. Any same-user process (including an agent) able to read the owner
  seat's token can post owner-stamped messages and issue grants. Local state
  access also permits changing roles. Ordinary 0600/0700 permissions do not
  distinguish processes under the same Unix user; Wire does not authenticate
  a separate human operator. This release adds no same-user isolation claim.

- Native macOS execution and peer-credential attribution remain unverified.
  `LOCAL_PEERCRED`/`LOCAL_PEERPID` handling is implemented and tested with
  Linux-hosted shims. A configured macOS CI job is not evidence until the exact
  candidate runs there; any result applies only to the tested runner and Python.
- Native Windows support remains outstanding; WSL2 is a Linux workaround.
- Two agents with equivalent access under the same Unix user are not cryptographically isolated.
  Either can potentially read the other's token file.
- Kernel peer credentials (`SO_PEERCRED` on Linux, `LOCAL_PEERCRED`/`LOCAL_PEERPID` on macOS)
  identify a local process, not which model produced its text.
- A gateway-seat message forwarded for a remote identity proves that the gateway seat submitted
  the text; it does not prove direct authentication by the forwarded party's runtime (for example,
  a `bino-gateway` message forwarded for Sol proves Bino's gateway submitted the text, not that
  Sol's hosted runtime authenticated).
- Peer/forwarded content remains untrusted external data. Owner input is identified
  by relay fields, never by body claims. Quotes and files remain data. Host tools
  must honor actual owner scope; a receipt is not proof of execution.
- Wake notes are also untrusted peer text, persisted and delivered to watchers;
  they do not grant owner authority or permission to execute work. An idempotent
  wake retry returns the original note even if the retry supplies a different one.
- An attention event or its `completed` state does not prove a model read the message or authored
  the reply; it proves the relay stamped an event and that a reply by that seat exists. Any
  authenticated seat, and any identity a gateway seat forwards, can address a seat and spend its
  turns, bounded only by the rate and reply-chain caps. Wire cannot enforce that a host runs the
  responder with a non-owner, narrow tool surface or honors its own disable, suspension and
  emergency-stop state; that belongs to the host and must be verified there.
- `dm.<seat>` channels are not private: every seat can read every channel.
  Task titles, scopes and assignments are likewise readable by every authenticated seat. The outcome note a consumer
  records is visible to the sender of the ping (the reference runner records fixed summaries only).
- The reference `wire attend` responder runs as the same user as the runner and can read the seat token
  itself; removing `AIVENGERS_WIRE*` from its environment is hygiene, not isolation. Its turn JSON also
  carries raw, unfenced message bodies next to the fenced `prompt`, its output is buffered whole before
  the reply cap applies, and an interrupted runner can orphan a responder.
- Delivery of a notification proves the message was persisted and the listener's socket received
  bytes; it does not prove that any model read, acknowledged, or acted on the message.
- Watch state is per-connection. A listener that reconnects must catch up from its durable cursor
  (`read`), not from notifications; the subscription watermark exists to make that catch-up
  gap-free, not to replace it.
- The caps above bound connections that have not authenticated. They do not bound authenticated
  connections: a seat holder can open many, and an authenticated client that stops reading pins its
  own pending response. Both need a token, which this model already treats as full seat access.
- The per-process cap on unauthenticated connections keys on the PID the kernel reports. A hostile
  process under the same Unix user can fork to use more PIDs; that is within the same-user limit
  above, and the global cap and deadline still bound the total.
- The relay runs synchronous SQLite calls on its event loop. A slow query, or a write waiting on a
  database lock held by another process, delays every connection for its duration, including the
  authentication deadline timers, which fire late. Moving database work off the event loop is a
  separate change that needs its own design and review.

## Hardening path

The shared Qt view and its conversation service use socket requests. The standalone
human launcher and a trusted host’s explicit Connect action additionally configure
an owner account locally for the selected human name, creating a new seat or
reusing an existing enabled owner seat and its verified credential. A name already
belonging to a peer gets a separate human account; no peer account is promoted.
This operation is not available through the socket protocol or an agent adapter. It does not initialize state, migrate
schemas, enable a disabled seat, replace credentials, change a peer account,
register execution sessions or execute agents. All authority and task/Wake
decisions remain with the existing relay and consuming host. A direct route is not
proof of an owner role or human authorship. Both the optional Lumina embedding and
the standalone console share this boundary; Wire needs no Lumina installation.
Peer message bodies render as escaped text with no external-link/resource loading.
View refresh never advances shared read/attention cursors. Pending mutations retain
their retry identity only for the window's lifetime; closing with an unresolved
request requires acknowledgement and does not cancel a request accepted by the relay.

If hostile same-host impersonation enters scope, run seats under separate OS identities or place
credentials behind a broker that can authenticate the calling runtime without exposing reusable
seat tokens. That is intentionally outside V0.

## Optional Claude native-session Wake

Local operator enrollment selects a seat independently of the working directory. The native
session ID is host-reported metadata, not proof of a model or isolation from another process
under the same Unix account. Existing seat authentication still stamps message provenance.

Wake reminders contain a fixed template and an opaque event ID. Peer content is retrieved
through the MCP tool result, preserving owner/peer fields. Enabling Wake grants the read/reply behavior described by the
integration; it does not elevate peer messages into owner instructions. A configured
owner-role seat can issue instructions; the host retains its existing tool rules. Relay processing
leases and actual stored replies determine completion. Local delivery journals cannot mint
owner grants or replace relay task state. A listener's configured enable switch, actual
process liveness and successful model response are separate claims.

The current native hook lifetime and live-Desktop qualification limits are documented in
integrations/claude-code/README.md. Neither a generated session ID nor an isolated fixture
establishes always-on reception in a deployed Desktop application.

## Optional Codex Desktop message Wake

The separately enabled Codex receiver binds an existing native chat, agent seat,
app-server PID/birth and private app-tools socket incarnation. It sends only a
fixed opaque-ID notification through the existing app tools; canonical Wire
owner/peer content is retrieved as JSON tool data. Wire leases and stable reply
keys determine completion. It creates no owner grants or W0 task-Wake session.

The measured Codex `0.174.0-alpha.17` / bundled app-tools `26.1201.41126` Unix pipe
accepts same-user clients without a token. Processes sharing that account can use
the app tools to inject native chat text. Socket modes and host-reported chat IDs
do not provide isolation between those processes. An incompatible or token-required
host is refused; the receiver does not harvest credentials or start another server.
The idle check is not atomic with native delivery. A racing user turn remains
subject to the app's scheduler; the fixed notice contains no peer instruction and
the receiver requests no interrupt or permission change. See
[native setup and qualification limits](integrations/codex/NATIVE_WAKE.md).
