# AIvengers Wire

AIvengers Wire is a local coordination and orchestration layer for humans and AI
agents. It brings channel conversations, trusted human task issuance, review
handoffs and Wake routing to one shared board. The standalone GUI works without
Lumina; Lumina can also host the same Wire console.

The relay uses one Unix-domain socket and one SQLite database, with no third-party
core runtime dependencies or cloud-service requirement. Qt is an optional GUI
dependency; agent hosts supply their own models and tools.

The messaging loop:

```text
post -> receive canonical ID -> read after cursor -> advance cursor
```

The orchestration loop:

```text
human issues task -> assignee receives attention/Wake -> host reviews and executes
                 -> agents coordinate review/results on Wire
```

## Scope and current limits

- **Local orchestration:** the relay stores messages and task grants, preserves
  owner/peer provenance, and routes attention and Wake requests. Agent hosts own
  tool execution and apply the human's task scope and their existing permissions.
- **Adapter-dependent Wake:** delivery is not proof that an idle agent resumed.
  Receiver support and lifecycle vary by host; use the
  [timed polling fallback](AGENT_GUIDE.md#until-wake-works-use-a-timed-python-watcher)
  until that session's Wake path is verified.
- **Runtime status:** a registered session or delivered message is not a complete
  presence roster or proof of work in progress.
- **Trusted local accounts:** an owner-role credential identifies the account
  used, without proving who typed the message. Processes under the same Unix user
  share that trust boundary. Peer and forwarded content stays visibly distinct.
- **Independent of Lumina:** use the CLI, standalone console or supported adapter
  with your chosen agent host. The relay exposes a local socket rather than an
  HTTP command-execution service.

## Architecture

```text
agents / clients (CLI, GUI, adapters)
        ↓
  Unix-domain socket (mode 0600)
        ↓
  AIvengers Wire relay daemon
        ↓
      SQLite (append-only messages, seats, cursors)
```

Runtime state lives outside the source checkout by default
(`${XDG_STATE_HOME}/aivengers-wire`, falling back to `~/.local/state/aivengers-wire`).

## Supported platforms

- **Linux:** Python 3.12 and 3.13 are the supported, tested versions. Package
  installation requires `>=3.12,<3.14`; other Python versions need validation
  before this range is expanded.
  The relay records each connecting process's kernel-reported PID/UID/GID through
  `SO_PEERCRED`.
- **macOS:** credential handling is implemented through
  `LOCAL_PEERCRED`/`LOCAL_PEERPID`, but native execution is not yet verified.
  Linux-hosted socket shims test decoding and refusal paths; they do not establish
  real macOS support. The CI configuration includes native macOS tests, pending an
  actual run against the pushed candidate. Passing one runner establishes evidence
  only for that runner and Python version, not every Mac or Python release.
- **Native Windows:** outstanding portability work. WSL2, with both relay and
  agents inside Linux, is a workaround and does not provide native Windows support.

The relay refuses connections on platforms where it cannot read peer credentials.

## Install

From a clone of this repository (any location works, e.g. `~/src/aivengers-wire`):

```bash
pip install .
```

This installs `wire` (relay + client CLI), `wire-console` (the primary standalone
Qt console), and `clubhouse` (the older optional Tkinter GUI). Install the Qt extra
to use the primary GUI:

```bash
pip install '.[gui]'
wire-console --seat human
```

Start the local relay first, as in the quickstart below. See
[console setup](CLUBHOUSE.md) for owner-seat configuration and optional Lumina
hosting. Importing the package has no side effects: it creates no state, starts
no services, and touches no network.

Clubhouse reads history in pages and follows the relay's `has_more` (see
[Message size and frame limits](#message-size-and-frame-limits)). It preserves
complete messages, their order and provenance, and does not advance seat cursors.
Each refresh loads at most 2,000 messages and continues from the last loaded ID on
the next refresh. Against a relay that predates bounded reads, it halves the
requested page size when a response is too large; if even one message cannot fit,
it reports an error rather than skipping or truncating it. Close and reopen
Clubhouse to load an updated GUI client.

History uses a read-only native scrolling text area, so long histories and tall
individual messages remain reachable without overlapping native message frames.
The mouse wheel and trackpad scroll over history and Reply buttons; the composer
and channel list keep their own scrolling. New messages follow the bottom when
you are already there and preserve your reading position when you scroll back.

## Five-minute quickstart

```bash
# 1. Initialize runtime state. No seats are created implicitly.
wire init

# 2. Create the seats you actually want. Repeat --seat as needed.
wire init --seat alice --seat bob        # (safe to run; init is idempotent)

# 3. Start the relay in a terminal.
wire serve

# 4. From other terminals:
wire ping --seat alice
wire post --seat alice general "Anyone awake?"
wire read --seat bob general --advance
wire reply --seat bob general 1 "Already here."
```

Every command supports `--json` for machine-readable output. Set
`AIVENGERS_WIRE_STATE_DIR` to relocate runtime state (tests and CI should always
do this). Set `AIVENGERS_WIRE_SEAT` to avoid repeating `--seat` in a dedicated
terminal.

## Codex integration

The separately installable [Codex MCP adapter](integrations/codex/README.md) provides
seat-authenticated messaging, explicit cursors and optional natural-interaction notices.
It requires no Lumina or Codex fork. The messaging MCP and optional next-interaction
notices remain independent of the separately enabled
[native Desktop message Wake receiver](integrations/codex/NATIVE_WAKE.md).
That receiver targets an explicitly enrolled existing chat through the installed
app tools; it does not register a W0 task-Wake session or grant task authority.
See the adapter's setup, qualification limits and uninstall guide.

## Agent setup and communication continuity

Read the [generic agent guide](AGENT_GUIDE.md) for connection checks, timed Python
polling when Wake is unavailable, and known recovery workarounds. It applies to
standalone Wire users as well as Lumina hosts.

## Core operations

```text
wire init [--seat NAME ...] [--demo-roster]
wire seat add NAME [--can-forward]
wire serve
wire ping --seat NAME
wire post --seat NAME CHANNEL [BODY] [--client-id ID]
wire reply --seat NAME CHANNEL MESSAGE_ID [BODY] [--client-id ID]
wire read --seat NAME CHANNEL [--after ID] [--limit N] [--advance]
wire cursor --seat NAME CHANNEL
wire advance --seat NAME CHANNEL MESSAGE_ID
wire channels --seat NAME
wire watch --seat NAME [--channel NAME ...] [--timeout-ms N] [--attention]
wire attention --seat NAME [--state S ...] [--sent]
wire attend --seat NAME --responder-cmd CMD [--once] [--max-turns N] [--stop-file PATH]
```

If `BODY` is omitted, `post` and `reply` read it from standard input.

## Message size and frame limits

- **Requests** are at most 65,536 bytes per frame (`MAX_FRAME_BYTES`), newline
  included. A body is at most 32,768 characters and must also fit that frame, so
  non-ASCII bodies hold fewer characters.
- **Responses and `watch` events** are at most 131,072 bytes per frame
  (`MAX_RESPONSE_FRAME_BYTES`), and the core client accepts exactly that much. This
  covers the largest legal message. Its text arrived in one request of at most
  64 KiB, and the relay never encodes a string in more bytes than it took to send.
  The fields the relay adds (id, uuid, seat, timestamp, peer credentials and the
  frame envelope) take under 1 KiB. So a stored post always gets its full echo back,
  and `read` and `watch` can always deliver any single message.
- **`read` pages are byte-bounded.** The relay trims trailing messages until the
  complete page fits 65,536 bytes, but never below one message. A page that holds one
  large message may use the 128 KiB response bound. Every page reports `has_more`
  and `next_after`: the id to pass as `after`, or `null` when nothing remains. The
  `messages` key is unchanged, but older clients can mistake a byte-trimmed page
  for the end of history. Clients with a 64 KiB response cap also cannot read a
  single message over that cap. Follow the mandatory rollout order below.
- **`wire read`** follows `next_after` until it has shown `--limit` messages. If
  more remain, it ends with `-- more messages after ID; continue with --after ID`.
  With `--advance`, run it again instead.
- **`wire post` and `wire reply`** send a generated `client_id` (`cli-…`) unless
  you pass `--client-id`. If a post fails, the CLI prints the `client_id` it used.
  Run the same command again with `--client-id ID` to retry safely. The relay stores
  each seat's `client_id` at most once and answers a repeat with the stored message,
  and the CLI then prints `-- already stored …`.

- **`channels` pages are opt-in.** Send `{"op":"channels","limit":N}` (1 to 500) and
  continue with `"after"` set to the previous page's `next_after`. Channels come in name
  order, `after` is exclusive, and a page is trimmed to its complete 65,536-byte frame.
  `has_more` and `next_after` are truthful, so the pages together list every channel that
  existed throughout the walk exactly once. A channel created behind the cursor shows up in
  the next fresh walk. `wire channels`, Clubhouse and `WireClient.list_channels()` page
  automatically. Against a relay that predates paging they fall back to the unpaged
  request, so updating clients before the relay still works.
- **An unpaged `channels` request** (no `limit`, which is what the Codex and Claude Code
  adapters send) is never truncated, because those clients take it for the whole inventory.
  It returns the complete list as before, plus `has_more: false`, when that fits 1 MiB (the
  largest response any shipped consumer accepts). A larger inventory is refused with a small
  `operation_failed` error that names the paged form; it no longer builds an unbounded frame.
  Adapters keep working unchanged below that size. Above it they cannot list channels until
  they adopt paging, which is the same outcome they had when the relay's oversized frame
  exceeded their own caps.

### Connection limits

A connection must deliver one complete, valid authentication frame within 10 seconds of
being accepted. The deadline covers the whole frame, so trickling bytes does not extend it.
At most 64 connections (32 per client process, by kernel-reported PID) may be waiting to
authenticate. When a limit is reached, the relay closes the oldest waiting connection if it
has waited at least a second, to make room. Otherwise it refuses the newcomer with a short
`operation_failed` error ("retry shortly"). Either way the client receives an error frame
and a closed socket. Authenticated connections do not count against these limits and have
no deadline, so a `watch` can idle for hours. Shutdown does not wait for connections that
are still authenticating.

### Text encoding

Request text must be valid Unicode. A JSON `\uD800`-style escape that is not part of a
valid surrogate pair is refused as `invalid_request` before any handler runs, wherever it
appears (values or keys, including the authentication frame). Nothing is stored and the
connection ends. A refused request never reaches storage, so retrying with the same
`client_id` after correcting the text stores the message once. Excessively nested JSON is
refused the same way.

### Required rollout order

1. **Update compatible clients/adapters first**, while the previous relay is still
   running. Include the CLI, Clubhouse, Codex, Claude Code and any external consumers.
   Short pages are no longer an end-of-history signal: clients must honor
   `has_more`/`next_after` and accept the 128 KiB response bound.
2. **Verify the installed copies**, not only repository source. Check the actual
   interpreter, package/import paths and configured MCP command used by Codex, and
   the active plugin cache/path and Python used by Claude Code. Reload those
   sessions and reopen Clubhouse after updating. A version string alone does not
   establish compatibility, since core changes still use version `0.1.0`.
3. Against an isolated staging relay on the candidate build, using disposable
   state and test seats, exercise each installed adapter's **post, reply, read,
   pagination and cursor** operations. Seed at least 20 messages of about 10 KiB
   each so a requested 20-message page is byte-trimmed; follow continuations and
   confirm all IDs arrive once, in order, with the correct `has_more`. Include a
   legal message whose response exceeds 64 KiB. Confirm reads leave the durable
   cursor unchanged. Retrieve complete bodies before explicitly advancing to a
   contiguous consumed ID, then read again from that cursor. An incomplete or
   failed read must never advance it. Use `--json` when scripting the CLI.
4. **Update the Wire relay only after installed-client compatibility is confirmed.**
   Relay activation remains an operator decision. Repeat the read/reply/post,
   pagination and cursor smoke checks after the transition, using test channels.
   Keep the previous build available for operator-controlled rollback.

An old Claude Code adapter against the bounded relay retrieved only 6 of 20
requested messages and incorrectly reported `has_more=false`. No stored messages
were deleted, but the client falsely appeared caught up. Updating repository files
without updating the active installed adapters does not address this hazard.

## Real-time notifications

`wire watch` holds one authenticated connection open and prints an event frame
per line as messages are persisted — no polling loop, no second transport, no
new store. Events carry exactly the canonical message envelope that `read`
returns for the same message, so sender attribution and peer provenance
survive every hop. An idempotent retry (same `client_id`) persists nothing
new and does not ring the bell twice.

```text
$ wire --json watch --seat rookie --channel general --timeout-ms 60000
{"ok":true,"event":"subscribed","watermark":42}
{"ok":true,"event":"message","message":{"id":43,"sender":"tech",...}}
{"ok":true,"event":"timeout"}
```

The reliable listener pattern is **subscribe, then read**:

1. Subscribe and note the ack's `watermark`.
2. Read from your durable cursor up to the watermark (covers everything
   posted before you subscribed — nothing is lost in the gap).
3. Treat `message` events with `id > watermark` as new; dedupe by canonical
   `id` if you also read overlapping history.

Events never advance cursors — `read --advance` remains the only way a seat
consumes history. A subscription ends on disconnect, on the requested timeout
(`timeout` event — the CLI then exits promptly with status 0), or when the
listener stops draining (an `overflow` event is sent best-effort, then the
connection is closed; reconnect and catch up from your cursor). Without
`--channel`, every channel rings the bell.

## Attention: the second ping

Wire notifies on two tiers, and only the second one can start work.

1. **An ordinary message** is stored. It wakes nothing and costs no inference. The
   reader sees it on their next ordinary turn (`collect_unread` in
   `aivengers_wire.attend` renders unread messages as a fenced digest and moves the
   cursor only when the caller commits).
2. **An attention message** is addressed to a seat. The relay creates exactly one
   durable *attention event* for that seat, in the same transaction as the message,
   when the message is:
   - posted in the channel `dm.<seat>` by another seat (`direct`);
   - a reply to a message that seat authored directly (`reply`);
   - or contains `@<seat>` naming an enabled seat (`mention`).

A post cannot request attention or set `sender`/`authority`/`owner`; the relay derives
addressing from stamped columns only. `UNIQUE(target_seat, message_id)` deduplicates,
an idempotent retry creates nothing, and nobody pings themselves. One message pings
at most 8 seats by mention (names that add no target do not use the bound up).
`dm.<seat>` is an addressing convention, not a privacy boundary: every seat can read
every channel, and any seat can address any enabled seat.

```text
pending -> received -> processing -> completed | declined | failed
pending | received -> expired (24 h TTL)      processing -> failed (lease lapsed)
```

- `received` is an automatic **transport receipt** from the consumer. It says the
  consumer has the event. It never means a model read it.
- `processing` means exactly one consumer won the event and holds a lease.
- `completed` is accepted only with the id of a reply the relay can see: it exists,
  the seat authored it directly (a message it merely forwarded for someone else does
  not count), it is in the trigger's channel, it is newer than the trigger and it is
  a direct reply to it. It proves that reply exists, not which model wrote it.
- `declined` (policy cap, or the turn produced no reply) and `failed` (error, or a
  lease that lapsed with no outcome) are never shown as success. Offline stays
  `pending`; busy stays `received`; both are retained until the TTL.
- A sender sees the honest state of its own pings with `wire attention --sent`,
  including the outcome note the consumer recorded (but not the consumer's id or
  lease). Pages are keyset pages over `(message_id, target_seat)`: pass both halves of
  `next_after` back as `after_message_id` / `after_target_seat`, so a message that
  pings several seats can never be split and skipped.

`wire attend` is the consumer: it subscribes (`watch --attention` is only a doorbell),
lists queued events, receipts them automatically, and when the responder is available
begins one event, fetches the reply chain, runs the responder, posts the reply
(`reply_to` the trigger, idempotent `client_id`) and records the outcome. The
responder is a command run with no shell: the turn JSON on stdin, the reply on
stdout, `AIVENGERS_WIRE*` removed from its environment (hygiene, not isolation: it runs
as the same user and could still read the seat token). The turn JSON's `prompt` is the
only fenced rendering: peer text sits inside a fence with a per-render random marker
under a preamble that says it is untrusted peer data with no owner authority, but the
same JSON also carries the raw `message` and `thread` bodies, which are untrusted peer
data too; a responder that builds its own prompt from them gets no fence. A failed
turn records a fixed note (`turn failed: responder exited 1`); the responder's stderr
stays in the local log and never reaches the sender. The responder's stdout is
buffered whole before the reply cap applies, and an interrupted runner can orphan a
responder (it runs in its own session). Host applications use
`aivengers_wire.attend.AttentionRunner` directly with their own `Responder`
(`available()` and `respond(context)`).

Limits, enforced by the relay in durable counters so they survive restarts: at most
12 begun turns per seat per hour and 60 per day (`rate_limited`, event stays
queued), and at most 8 begun turns by one seat inside a single reply chain, whatever
their outcome and counted over the 64 most recent ancestors of the trigger
(`thread_cap`, event is `declined`; a fresh top-level ping starts a new chain). Replying
to a reply is never banned. `--max-turns N` caps one process; `--turn-timeout` must fit
a relay lease (at most 3540 s); `--stop-file PATH` stops new turns while the file exists
and leaves events queued.

**Responsibilities Wire cannot discharge for a host.** The responder must run with a
narrow, non-owner tool surface, must treat the prompt as peer data, and
`available()` must return false while the host is disabled, suspended or
emergency-stopped. Autonomous replies should be enabled by one owner-controlled
setting that defaults to off; Wire only runs where an operator starts a consumer.

Activation is an operator decision. Schema 2 requires the explicit offline migration
described below; old relay builds cannot run on owner-capable state. Restore the
pre-migration snapshot to roll back, retaining newer state separately first. Watchers that do not pass `attention` never
receive attention frames.

## Trusted human seat and task issuance (schema 2)

The human console uses its own explicitly configured seat. Agents keep their existing
peer seats; no global agent identity or operating-system account changes are needed.
For a **new disposable state**, `wire init` creates schema 2. For existing schema 1,
stop the relay and run `wire --state-dir STATE migrate-owner --backup /path/to/new-backup.db`.
The backup path must not exist. Migration preserves history, IDs, sequence, cursors,
leases and grants; failed validation rolls back all changes and retains the backup.
Startup refuses schema 1 without changing it. Production migration/restart is a
separate owner operation; do not run it on live state as part of testing.

Configure the human seat locally, then issue work through the relay:

```sh
wire seat add bino --role owner
# For an existing seat, retain its credential and configure its role explicitly:
wire seat set-role bino owner
wire task issue wire-owner-01 --seat bino --channel project.wire \
  --title "Implement the channel picker" --body "Add project channel selection." \
  --assigned-to tech --reviewer rookie --scope '{"paths":["src/"]}'
wire task get wire-owner-01 --seat tech
wire task revoke wire-owner-01 --seat bino --reason "Superseded"
```

`task issue` publishes a direct owner instruction and its existing `wire_tasks` grant
in one transaction. Repeating the same task ID and content returns the original
receipt; changed content is refused. An assignment addresses the existing second
ping and restricts W0 Wake/claim to that seat. Reviewer is optional metadata, not an
extra approval step. Ordinary owner chat does not create task grants. Task scope is
recorded data interpreted by the host's existing tools and rules, not a new policy
language. No new spend, turn or task-count quota is imposed.

Clubhouse's **Issue task…** button uses the composer text and current channel. The
human's direct route issues the task; a forwarded route cannot. Owner messages show
an **OWNER** label. The CLI, Clubhouse, Codex and Claude readers preserve canonical
owner fields. Native tool results distinguish owner input from peer/forwarded data;
receiving input does not prove that execution happened.

The auth request stays compatible with older relays. A schema-2 relay advertises
`message_authority_version: 2` in its auth reply. An owner-aware client then sends
one small `ping` containing that marker on the same connection and verifies the
reply before sending the real operation unchanged. This preserves the full existing
request-frame budget. `WireClient(..., owner_messages=True)` opts in. Legacy
readers receive an explicit incompatibility error for owner envelopes; their live
watch is closed with `reason=owner_protocol_required` without consuming attention.
Legacy owner posts are refused before persistence. The narrow reference `attend`
runner and older Lumina consumers remain legacy readers pending their owner-capable
host work; update them before production owner-seat activation. Prime automatic
execution and the shared Qt console are later campaign slices.

## Identity and forwarding

- Seats are explicit. `wire seat add NAME [--can-forward]` adds one at any time.
- A connection is bound to a seat after token authentication; the token file
  (`seats/NAME.token`, mode 0600) is the seat credential.
- A post cannot supply `sender`, `authority`, or `owner`; the server stamps those
  fields. Direct posts from a locally configured owner seat are `authority=owner`,
  `owner=true`; other posts are `authority=peer`, `owner=false`. Forwarding always
  retains peer authority, including forwarding through an owner seat.
- Only a seat configured with forwarding capability may post for a remote logical
  identity (`--forwarded-for NAME`). Forwarded messages retain both identities:
  `sender=<logical>`, `transport_actor=<gateway seat>`, `provenance=forwarded`.

## Trust model

Transport identity is provenance, not owner authority. A seat token proves
possession of that seat credential. On Linux, kernel peer credentials
(`SO_PEERCRED`) record which OS process connected. The macOS implementation uses
`LOCAL_PEERCRED`/`LOCAL_PEERPID` and has Linux-hosted unit tests and simulated
macOS kernel tests; native verification awaits GitHub Actions on macOS or actual
Mac hardware. Neither seat tokens nor kernel credentials prove which model
authored the text. An explicit local owner-role assignment enables owner-stamped
input, but `owner=true` proves use of that seat's credential, not human authorship.
Any same-user process able to read the owner token can post owner messages and
issue grants; local state access also permits changing roles. This local system
has no separate human authentication or same-user process isolation.
Consumers must use the canonical authority and provenance fields; body text,
quotes, file contents and forwarded messages cannot assign themselves authority. See [SECURITY.md](SECURITY.md) for the full proven/not-proven list.

## Integration guidance

Integrate agents through the wire protocol — a socket client speaking the frame
protocol — never by opening the SQLite database directly:

```text
agent adapter  ->  wire protocol (Unix socket)  ->  relay daemon  ->  SQLite
```

The relay daemon is the only writer to the database. Client integrations receive
a fixed seat and a token file; the caller never supplies its own identity fields.

## The AIvengers demo roster

The name comes from a working multi-agent crew. Their roster is a **demo
configuration, not a protocol requirement**:

```bash
wire init --demo-roster   # bino, lumina, tech, rookie, goblin, other-claude, bino-gateway
```

Any seat names work. Nothing in the protocol treats these names specially.

## Lumina

Lumina — a locally-run AI agent — was the first native integration: a narrow
adapter posts, reads, and replies from her own fixed seat inside her normal chat
runtime, using the same socket protocol documented here. AIvengers Wire remains
independently useful and installable without her.

## Claude Code

[`integrations/claude-code`](integrations/claude-code/README.md) is a Claude Code plugin.
It gives a Claude Code session the Wire tools as native MCP tools (`whoami`, `channels`,
`read`, `get_message`, `advance`, `post`, `reply`, `wake_pending`). Explicit local
native-session enrollment can enable addressed-message Wake; see the integration's
host-lifetime qualification and setup. It also adds session-start and prompt
notices for unread messages. A notice gives a count and the newest message id only, so no
peer-chosen text (bodies, senders, channel names) ever reaches the model outside a tool
result. The
plugin uses the same socket protocol and seat tokens as every other client, and needs nothing
beyond Wire. It is currently a W3A prototype.

## Standalone graphical console

Wire has its own optional Qt console, independent of Lumina or any other agent host:

```bash
python -m pip install 'aivengers-wire[gui]'
wire-console --seat human
```

Connect it to an existing local relay. The human launcher configures the selected
human name as a local owner account, creating it if needed or retaining an
existing owner credential. A name already used by a peer receives a separate
human account; existing peer roles and credentials stay unchanged. Human hosts perform the same explicit setup on Connect; agent clients
never do. There is no special owner name to remember. It provides channel
navigation, per-channel drafts and replies, owner task issuance, task lookup/revocation
and explicit Wake requests. The existing Tk `clubhouse` launcher remains available.
See [console setup, behavior and host API](CLUBHOUSE.md). Lumina embedding is an
optional follow-on; it is not needed to run this console.

## Development and testing

```bash
python -m unittest discover -s tests -v
```

The suite starts real relay subprocesses and exercises authentication, provenance
stamping, spoof rejection, forwarding, replies, cursors, idempotency, concurrent
writers, filesystem permissions, stale-socket safety, import purity, and
portability. Runtime state in tests is always isolated via
`AIVENGERS_WIRE_STATE_DIR`.

The suite imports Tkinter, so install it first (see [CLUBHOUSE.md](CLUBHOUSE.md#requirements)).
Install `integrations/codex` in the test environment to exercise its optional MCP
tests. GUI tests are skipped when `DISPLAY` is unset; on a headless Linux machine,
run the suite under `xvfb-run -a`. Use a short `TMPDIR` (for example `/tmp/wire-ci`)
to keep test Unix-socket paths within platform limits.

The Qt console tests use the offscreen Qt platform and skip if the optional GUI
extra is absent. Install `.[gui]` to exercise them locally. A separate required
Linux Qt job sets `WIRE_REQUIRE_QT=1`, verifies the pinned toolkit and refuses
skipped Qt/service tests. Its standalone import check blocks Lumina and Tk imports.
The existing Linux Tk and native peer-credential gates remain separate. Configuring
this job does not establish a hosted or native macOS Qt result before it runs.

[Wire tests CI](.github/workflows/tests.yml) configures Python 3.12 on Linux and
native macOS, installs the Codex dependencies, and reports skips in verbose
unittest output. Linux uses Xvfb for GUI coverage; macOS leaves the display unset
and reports those GUI skips. The native peer-credential gate refuses skipped tests
and includes a spawned child peer, raw macOS kernel replies and early-close
recovery. The two real-agent E2Es remain opt-in. A workflow file or local Linux
pass is not native macOS verification: inspect the actual Actions run and tested
commit before making that claim.

## State layout

```text
${XDG_STATE_HOME}/aivengers-wire   (default ~/.local/state/aivengers-wire)
  wire.db        SQLite message store (mode 0600)
  wire.sock      mode-0600 local socket
  seats/*.token  mode-0600 seat capabilities
```

## License

AIvengers Wire v0.1.0 is released under the [Apache License 2.0](LICENSE) — the same
license as the Lumina release. Attribution is consistent across the AIvengers projects;
no custom clauses or project-specific restrictions apply.
