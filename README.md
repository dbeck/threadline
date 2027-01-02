# Threadline

The [`threadline-store` crate](crates/store/README.md) stores capture data
and retrieves it by SHA-256. Its README includes a runnable example and
describes the on-disk format.

Build and test the workspace with Rust 1.89 or later and a C compiler.

```sh
cargo build --workspace --locked
cargo test --workspace --locked
```

## Forward requests

Start the proxy with a listener address and an HTTP or HTTPS destination.
Repeat `--route` to serve several destinations.

```sh
target/debug/threadline proxy --route '127.0.0.1:8787=http://localhost:11434'
```

Point the client at `http://127.0.0.1:8787`. If the destination URL includes a
base path, the proxy prefixes each incoming path with it and keeps the query.
The listener speaks HTTP/1.1. HTTPS destinations use the system trust roots.

Both bodies stream as bytes, including compressed content. The proxy forwards
the upstream status and strips hop-by-hop headers and trailers. It supports
chunked transfer framing and rejects other transfer codings, tunnels, and
protocol upgrades. Without `--store`, the proxy forwards traffic without recording it.

The bound address is printed on stderr. Use listener port zero to let the OS
choose a port. Ctrl-C stops new work and gives active exchanges 30 seconds to
finish. A refused upstream connection returns 502 and a connection attempt
that exceeds 10 seconds returns 504. If the upstream body fails after headers
have been sent, the client receives an incomplete response.

## Record conversations

Add `--store DIR` to record what the proxy forwards. Threadline recognizes
OpenAI-compatible chat and the Anthropic Messages API by the request path. For
example, to record a local server and the Anthropic API in the same store, run

```sh
target/debug/threadline proxy --store ./conversation \
  --route '127.0.0.1:8787=http://127.0.0.1:11434' \
  --route '127.0.0.1:8790=https://api.anthropic.com'
```

Each `--route LISTEN=URL` tells Threadline to listen at `LISTEN` and forward
requests received there to `URL`. To select a route, point your client's base URL at
that listener. For the routes above, that is `http://127.0.0.1:8787/v1` in an
OpenAI client and `http://127.0.0.1:8790` in an Anthropic client. Claude Code
reads it from `ANTHROPIC_BASE_URL`. If one model server becomes unavailable,
the other route continues serving requests.

Once all listeners are ready, Threadline prints their addresses in
command-line order. Set the listener port to `0` to let the operating
system choose an available port.

Each listener can serve multiple conversations. Between turns, a conversation
can continue on another listener and with the other protocol. 

To choose the protocol of a route yourself, put it first, as in
`--route openai=LISTEN=URL`.

| Protocol | Requests recorded as conversations |
| --- | --- |
| `auto`, the default | Paths that end in `/chat/completions` as OpenAI chat and paths that end in `/v1/messages` as Anthropic Messages |
| `openai` | OpenAI chat at any path |
| `anthropic` | Anthropic Messages at any path |
| `raw` | None |

Requests ending in `/messages/count_tokens` keep metadata only under every
protocol.

The path is the one the client sends, without the query. All other requests
keep metadata only. Use `openai` or `anthropic` for a chat endpoint at an
unusual path. The `raw` protocol is unrelated to the `--raw` option, which
keeps the original bytes on every route. Without `--store` the protocol has no
effect.

Everything after the listener's `=` belongs to the destination URL, so a base
path such as `/model=x:openai` is forwarded intact.

Use an empty or missing directory for the first run. Reuse it to continue
recording after a restart. Only one writer can open a store at a time.

After sending a chat request, read the latest work turn in another terminal.
The same commands work after the recorder stops.

```sh
target/debug/threadline --store ./conversation turn list --kind work --limit 1
```

Copy the first field into `turn_id`. The steps include the user's message,
the answer and any tool calls and results. The context lists earlier steps
recalled at the start of the turn. The sections include the system prompt
and tool definitions when supplied.

```sh
turn_id=00000000-0834-702f-a1a9-5b801bd3dd06
target/debug/threadline --store ./conversation turn steps --turn-id "$turn_id"
target/debug/threadline --store ./conversation turn context --turn-id "$turn_id"
target/debug/threadline --store ./conversation turn sections --turn-id "$turn_id"
```

Pass a step's third field to `step content` or a section's third field to
`section content`. Quote the reference with single quotes to preserve the
dollar sign.

Recording stores parsed conversations and exchange metadata by default.
Prompts, reasoning, tool arguments and results may contain sensitive
information. Adding `--raw` also retains the original request and response
body bytes on every route, including credentials that the parser may
redact from the conversation.

### Reasoning inside answers

Some models write their reasoning into the answer between `<think>` and
`</think>`. Threadline records it separately from the answer. If a server sends
the tags differently, choose a mode with `--inline-thinking MODE`.

| Mode | OpenAI answers |
| --- | --- |
| `auto`, the default | Text between the tags is reasoning. |
| `always` | Text is reasoning from the start until a closing tag. Use it for servers that leave out the opening tag. |
| `never` | Tags are ordinary text. |

The mode applies to every OpenAI route. Anthropic answers are recorded the same
way in every mode. Outside reasoning, tags in Markdown code are ordinary text.
Inside it, the next closing tag ends the reasoning even in code. In `always`, the
answer starts inside reasoning.

`always` also records an answer without a closing tag as reasoning. Use a separate
process and store for models that do not reason this way. If a conversation moves
from an OpenAI route to an Anthropic route, such an answer no longer matches the
recorded one. It is recorded again in a `history` turn, which starts a second
session if the client sends no session identity.

A compaction summary without a closing tag is also recorded as reasoning. Its
session is then linked to the conversation only if the client sends the session
identity with the compaction request.

Keep one mode for each store. Changing it leaves earlier recordings as they are,
but a conversation that continues can be recorded again in the same way.

### Keep the original bytes

Give `--raw` once to retain every transport event and both bodies as they were
received, including compressed content. Restarting without `--raw` leaves earlier
raw data intact. An interrupted transfer may leave only a prefix.

The events are in the SQLite `event` table and the body chunks are stored by
SHA-256. For one exchange, order rows by `event_id` to recover the observation
order. Use the [exchange commands](#inspect-raw-exchanges) to read them.

### Other requests and capture issues

The recorder parses POST requests only. On `openai` and `anthropic` routes it
also accepts custom JSON endpoints with a top-level `messages` field. The route
then decides how a request is read, so messages sent through a route of the
other protocol can be stored incomplete. Model discovery, embeddings, file
uploads and token counting leave metadata only unless `--raw` is given. The
recorder keeps the connection ID, method, path without query, session identity,
User-Agent, SDK fingerprint, retry count and any `anthropic-version` and
`anthropic-beta` headers. It also records upload completeness, status,
streaming flag, response content encoding, provider and load-balancer request
IDs, provider receive time, byte counts, duration and any failure cause.
Requests on the same client socket share a connection ID. The session identity
is the first nonempty value from `session_id`, `x-client-request-id`,
`x-session-affinity` or `x-session-id`, in that order, or `prompt_cache_key`
from an OpenAI chat request body. Cookies and authorization headers are
excluded.

Read `parsed_change.inputs_json` in `change_seq` order in
`./conversation/store.db` for exchange metadata. The `capture_issue` table
records parsing, attribution and recovery issues. An `unresolved` issue means
that the recorder could not reconstruct the earlier messages from the response
ID an Anthropic request continues. Both tables identify the exchange by
`exchange_id`. Malformed chat bodies can leave an `unparsed` issue while
forwarding continues. A writer failure stops all listeners.

### Shutdown and recovery

Ctrl-C stops new connections on every listener, gives active exchanges
30 seconds to finish in parallel, then drains the writer and saves a
checkpoint. A missed deadline or a failed checkpoint results in a nonzero
exit.

After a hard stop, reopening the store restores committed changes. Buffered
prose and draft tool arguments are lost. A committed tool call survives
and can receive a result on a later connection. An unfinished exchange gets
one `interrupted` issue. If the response outcome was already committed, it
stands even if the HTTP connection had yet to close. Recovery leaves raw
chunks as recorded and never reparses them.

## Run scripts

A [Rhai](https://rhai.rs/book/) script can react to a conversation while it is being
recorded. This one prints every answer and the number of steps in each finished turn.
Save it as `answers.rhai`:

```rust
fn on_step_completed(step) {
    if step.direction == "response" && step.kind == "Prose" {
        log("info", content(step.content_ref));
    }
}

fn on_turn_completed(turn) {
    let steps = turn_steps(turn.turn_id);
    log("info", `turn ${turn.seq} is complete after ${steps.len} steps`);
}
```

```sh
target/debug/threadline --store ./conversation proxy \
  --route 127.0.0.1:8787=http://127.0.0.1:11434 --script answers.rhai
```

Repeat `--script` to run several scripts. Scripts observe only: they change neither the
traffic nor the recording, and a slow or failing script delays neither.

A script defines a function for each event it wants:

| Function | Called with |
| --- | --- |
| `on_step_completed` | A step that was recorded |
| `on_turn_completed`, `on_turn_terminated` | A turn that ended, or that a new message replaced before it was complete |
| `on_turn_updated` | A turn whose kind was corrected, for example to `side` |
| `on_session_completed` | A session that another one replaced |
| `on_model_event` | Each of these events, after the function above |

The argument holds the recorded fields of the step, turn or session, with the event name in
`type` and an ID in `event_id`. Values that were not recorded are `()`. A step with content
also has a `content_ref`. Inside these functions, `this` is a map that keeps its values
between calls.

Events are sent once, after the data is stored, and a restart does not repeat them.
Events that a script has not handled when the proxy stops are lost.

These functions read what is stored at the time of the call:

| Function | Returns |
| --- | --- |
| `content(content_ref)` | The text of a step or section |
| `step_by_id(id)`, `turn_by_id(id)`, `session_by_id(id)`, `section_by_id(id)` | The recorded fields |
| `session_turns(session_id)` | The turns of a session |
| `turn_steps(turn_id)` | The ID, number, kind and `content_ref` of each step |
| `step_sections(step_id)` | The ID, position, kind and `content_ref` of each section, such as the system prompt |
| `context_entries(step_id)` | The earlier steps that a `UserContext` step recalls. `target_id` is the ID of the recalled step |

Scripts can also call:

- `log(level, message)` to write a message. The level is `trace`, `debug`, `info`, `warn` or
  `error`.
- `parse_json(text)` to turn JSON into maps and arrays.
- `window_view(text, position)` to shorten long text to its start, the part at a byte
  position and its end.

### Follow the traffic

Scripts also receive the traffic itself, including requests that are not part of a
conversation. This example reports each tool call and the size of each answer:

```rust
fn on_tool_call(event) {
    log("info", `${event.name} ${event.arguments}`);
}

fn on_response_complete(event) {
    log("info", `${event.finish_reason} after ${event.completion_tokens} tokens`);
}
```

[`scripts/diagnostics.rhai`](scripts/diagnostics.rhai) is a complete script that prints
requests, tool results, answers and failures as they happen. Run it with
`--script scripts/diagnostics.rhai`.

| Function | Called when | Fields |
| --- | --- | --- |
| `on_exchange_started` | The headers of a request arrived | `headers`, `session_id` |
| `on_request_complete` | The upload ended or broke off | `body`, `body_issue`, `body_bytes`, `complete` |
| `on_request_sent` | The whole request was passed to the provider | |
| `on_upstream_responded` | The headers of the response arrived | `status`, `headers`, `streaming` |
| `on_response_frame` | A frame of an event stream arrived, or a whole body | `raw` |
| `on_response_chunk` | A frame added text. A frame without text, or a whole body, gives one chunk of the stream `Raw` | `stream`, `piece`, `assembled`, `raw` |
| `on_response_block` | A content block of an Anthropic response ended | `ordinal`, `index`, `kind`, `provider_type`, `content`, `id`, `call_id`, `name` |
| `on_tool_call` | The response ended, once for each call | `index`, `id`, `name`, `arguments` |
| `on_response_complete` | The response ended | `content`, `thinking`, `finish_reason`, `outcome`, `res_bytes` and the token counts |
| `on_upstream_failed` | The proxy answered with an error in place of the provider | `error` |
| `on_exchange_finished` | The exchange ended in any way | `req_bytes`, `res_bytes`, `duration_ms` |
| `on_event` | Each of these events, after the function above | |

Every event also has `type`, `exchange_id`, `connection_id`, `method`, `path`, `protocol`,
`emitted_at` and `emitted_at_ms`. Chunks, tool calls and completed responses name the
response in `response_id`, `response_created` and `served_model`.

`stream` is `Prose`, `Thinking`, `InlineThinking`, `ToolCall` or `Raw`, and `assembled` is
the text of that stream so far. For a tool call, it is the arguments of that call so far.
Text arrives as the provider sent it, while the recorded text is normalized.

If the client leaves or the provider breaks off before the response ended, there is no
`response_complete`, unless the provider had already returned an error or sent invalid data.
`request_complete` contains the body only if it is valid JSON, because MCP tokens are
removed from it first. Otherwise `body` is empty and `body_issue` has the reason.

These functions run on a thread of their own, so their `this` is not the one of the
functions for recorded steps, turns and sessions.

### Script output

Messages and script errors go to stdout. Set `RUST_LOG` to choose the levels, which start at
`info` by default. Scripts can print prompts and answers, so treat this output as sensitive.

## Browse recorded conversations

Show the recorded sessions as web pages on the local machine.

```sh
target/debug/threadline --store ./conversation browse
```

Open the address printed on stderr, `http://127.0.0.1:8788` by default. `--addr`
selects another one. The pages have no login, so only loopback addresses are
accepted. The browser never changes the store and can run while a proxy records
into it. Ctrl-C stops it.

The proxy can also serve the pages itself, so one process records and shows the
conversations:

```sh
target/debug/threadline --store ./conversation proxy \
  --route 127.0.0.1:8787=http://127.0.0.1:11434 --ui
```

`--ui=127.0.0.1:8799` selects another address. On Ctrl-C, the browser stops
accepting connections immediately, and active exchanges have up to 30 seconds to
finish.

The overview counts the recorded data, tokens and models. A session page lists
the turns, each titled by the message that opened it, with filters for kind and
status. Turns of Claude Code subagents appear in the page of their main session,
and each subagent also has a page of its own.

A turn page shows the steps in order, with filters for kind and direction. Tool
results appear under their calls, and the opening context lists the steps recalled
from earlier turns. Messages are rendered as Markdown with their embedded images.
Nothing is loaded from other addresses. Long content is cut, and **Show full
content** loads the rest. Without JavaScript, or if the content is over 32 MiB, open
the step to read it.

Every step, section and stored content has a page of its own. A step page shows the
recorded metadata, the reference for `step content` and the ID for `exchange show`,
which needs a recording made with `--raw`. Content is shown in parts of 128 KiB,
binary data as hexadecimal. The page checks the whole content against its hash and
offers the original bytes as a download.

The search first looks for a session, turn, step or section by the start of its ID,
for a content reference or hash, and for a whole exchange ID or ID from the provider. If
it finds none, it searches the text of steps and sections, newest first. Unlike
`step search`, this includes the system prompt. A page ends after 50 matches or half a
second, but always finishes the content it is reading. **Resume search** continues the
search. A missing or damaged file is reported as an error.

Some thinking arrives only as a signature without text. The page then shows the
size and label of the signature and explains how to ask for readable summaries.

A dash marks a token count that no response reported. The share of cached input
is also a dash if a response reported only one of prompt and cached tokens.

## Inspect raw exchanges

These commands need a recording made with `--raw`. Exchanges recorded without
it are not listed. List the 20 newest exchanges, or use `--limit N` to change
the number of rows. You can run these commands while the proxy is recording.

```sh
target/debug/threadline --store ./conversation exchange list
```

The tab-separated fields are exchange ID, start time in Unix microseconds,
method, path, outcome, failure cause, provider status, proxy status, request
bytes, response bytes, and whether the upload completed. A dash marks an
absent value. An exchange is `interrupted` when the reader sees no terminal
event yet, including while a request is still in flight.

Copy the first field into `--exchange-id`. The first command prints the full
recorded events as JSON Lines in sequence order. The second writes the
verified response body, preserving compression and binary data. Use
`--direction request` for the upload.

```sh
target/debug/threadline --store ./conversation exchange show --exchange-id 01930000-0000-7000-8000-000000000001
target/debug/threadline --store ./conversation exchange content --exchange-id 01930000-0000-7000-8000-000000000001 --direction response > response.bin
```

Add `--decode` to remove HTTP content encodings from either direction.
The reader supports `identity`, `gzip` (including `x-gzip` and concatenated
members), zlib-wrapped `deflate`, `br`, and `zstd`. It removes stacked
encodings in reverse order, including across repeated headers. Output can
still be binary.

```sh
target/debug/threadline --store ./conversation exchange content --exchange-id 01930000-0000-7000-8000-000000000001 --direction response --decode > decoded.bin
```

A complete upload remains readable after a failed response. For an incomplete
body, `exchange content` exits with code 1 and empty stdout. Add
`--allow-partial` to retrieve the observed prefix with a warning on stderr.
The reader checks every selected chunk before sending bytes to stdout.
With `--decode`, it also verifies the entire encoding chain first. An
unsupported coding, truncated stream or bad checksum leaves stdout empty
even with `--allow-partial`. Omit `--decode` to inspect the captured bytes.
An output error can leave a prefix in the destination.

## Verify a capture

To check a completed or copied capture, run the built executable from the
workspace root with the directory containing `store.db` and `blobs/`.

```sh
target/debug/threadline --store ./conversation store verify
```

The command opens the database read-only and checks each indexed file's path,
codec, size, and SHA-256 digest. The check covers files listed in the blob index.

| Exit code | Output |
| --- | --- |
| 0 | The number of verified indexed blobs on stdout. An empty index reports zero. |
| 1 | Store errors or damaged blobs on stderr. Blob problems are listed in digest order. |
| 2 | A command-line usage error on stderr. |

## Read the content of a step

List up to 20 steps with a content hash, newest first. Each line identifies
one occurrence. Steps with the same timestamp are ordered by step ID, and
steps with unknown timestamps come last.

```sh
target/debug/threadline --store ./conversation step list
```

Copy one reference into `step content` to extract its verified bytes. Single
quotes preserve the dollar sign.

```sh
target/debug/threadline --store ./conversation step content '$Prose:00000000-044c-7de3-a903-022c8be51523:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
```

The command opens the capture read-only and checks all three fields against
one recorded step. On success it writes the verified bytes to stdout exactly
as stored, including binary content. A lookup or integrity error leaves stdout
empty, prints the error on stderr, and exits with code 1. Usage errors exit
with code 2. SQLite may create `store.db-wal` and `store.db-shm`
when a reader opens a database configured for write-ahead logging.

## Find a text

Search the content of the recorded steps for a text. The search is
case-sensitive.

```sh
target/debug/threadline --store ./conversation step search 'connection refused'
target/debug/threadline --store ./conversation step search 'connection refused' --session-id 00000000-044c-7eb6-8c7b-d9f7f9ce2ea9 --limit 5
```

Each line gives the content reference, turn ID, direction (`request` or
`response`), and an excerpt around the first match, separated by tabs. A dash
means the step has no recorded turn. Control characters in the excerpt are
escaped. Copy the reference into `step content` to read the whole content, or
the turn ID into `turn steps` to read the rest of the turn.

Matching steps appear in the same order as in `step list`. Use `--limit N` to
request up to N matches instead of 20. A text without matches produces empty
output. The search does not cover sections such as the system prompt, which the
search of [`browse`](#browse-recorded-conversations) does.

Each content is verified before it is searched. If a file is missing or damaged,
the command prints the error, leaves stdout empty, and exits with code 1.

## Follow a step back to its turn

Pass a reference from `step list` to `turn steps` to see the question, tool
activity, and other occurrences recorded in the same turn.

```sh
target/debug/threadline --store ./conversation turn steps --from-step '$Prose:00000000-0000-7000-8000-000000000007:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
```

Each line contains the sequence number, step kind, and content reference,
separated by tabs. A dash means the sequence or content reference is missing.
Steps appear in sequence order, with ties ordered by step ID and unnumbered
steps last. To read a tool result, copy its third field into `step content`.

```sh
target/debug/threadline --store ./conversation step content '$ToolResult:00000000-0000-7000-8000-000000000006:a12b7cb43c9d9134b5bb1b35e9096b66775d9e92e7611d1cc92b02edd6782a87'
```

## List recorded sessions

List the 20 most recently started sessions.

```sh
target/debug/threadline --store ./conversation session list
```

Each row gives the session ID, the start time, the time of the last request, and
the number of turns, separated by tabs. Times are Unix microseconds. The
response to the last request can end later. Sessions with the same start time
appear in ascending session ID order. Use `--limit N` to request up to N
sessions.

Copy the session ID from the first field to list only the turns of that session.

```sh
target/debug/threadline --store ./conversation turn list --session-id 00000000-044c-7eb6-8c7b-d9f7f9ce2ea9
```

## Count responses and tokens

Show what a session used, the whole store, or the responses of one UTC day.

```sh
target/debug/threadline --store ./conversation session stats --session-id 00000000-044c-7eb6-8c7b-d9f7f9ce2ea9
target/debug/threadline --store ./conversation store stats
target/debug/threadline --store ./conversation store stats --day 2026-12-31
```

Each line gives a name and a value, separated by a tab. A `model responses` line
gives the model that answered and its number of responses, with the most used
model first. A dash means that no response reported the count or, in place of a
model, that the response named none.

| Lines | Counted |
| --- | --- |
| `tool calls`, `tool results` | Calls made by the model and results sent back to it. Tools run by the provider are left out. |
| `recalled tool calls` | Earlier calls listed in the opening context of a turn, once for each turn that lists them |
| `responses` | Responses with recorded content, including interrupted ones |
| `responses without usage` | The responses that reported no tokens, which the token lines do not cover |
| Token lines | The counts reported by the provider. Prompt tokens include cached tokens and cache writes, and completion tokens include reasoning tokens. If a provider reports no total, prompt and completion tokens are added up when both are known, and so are cache writes reported by duration. |

A response belongs to the day it ended. With `--day`, only the responses, tokens
and models are shown.

## List recorded turns

List the 20 most recently started turns across sessions. The second command
selects turns in which the model finished responding to the human's main task.

```sh
target/debug/threadline --store ./conversation turn list
target/debug/threadline --store ./conversation turn list --kind work --status completed
```

Each row gives the full turn ID, owning session ID, sequence number within
that session, turn kind, and lifecycle status, separated by tabs. Turns
with the same start time appear in ascending turn ID order. The filters
`--session-id`, `--kind` and `--status` match stored text exactly and apply
before the limit. Use `--limit N` to request up
to N matches, where N is a positive integer.

A store without turns or a filter with no matches produces empty output.

Copy the full turn ID from the first field to read that turn's steps. To read
an answer, pass the content reference from its prose row to `step content`.
For example, the following commands open a listed turn and read its answer.

```sh
target/debug/threadline --store ./conversation turn steps --turn-id 00000000-0834-702f-a1a9-5b801bd3dd06
target/debug/threadline --store ./conversation step content '$Prose:00000000-0884-7b36-881d-d48af16858ed:a7c9985d46ca5719357525cc365641e45d6882fb66949d4c08989883f8148c8b'
```

A recorded turn with zero steps succeeds with empty output. An unknown turn ID
produces an error and exits with code 1.

## Read a whole turn

Show the question, tool activity and answers of one turn together. Copy the turn
ID from `turn list` or `step search`.

```sh
target/debug/threadline --store ./conversation turn show --turn-id 00000000-0834-702f-a1a9-5b801bd3dd06
target/debug/threadline --store ./conversation turn show --turn-id 00000000-0834-702f-a1a9-5b801bd3dd06 --full
```

The output starts with the turn's kind, status, times in Unix microseconds, and
the number of earlier steps recalled at its start. The steps follow in order,
grouped by the request or response they belong to. Each request gives the model
asked for, the retry count and the user agent. Each response gives its ID, the
model that answered, the finish reason and its tokens. The last line adds up the
tokens of the turn. A dash marks a missing value.

Content is cut to one line of 120 characters, and a tool call shows the size of
a `content` argument instead of its text. `--full` prints the whole text and the
complete arguments. When a message or tool result contains images,
audio or files, both forms show each attachment as its type in brackets. Control
characters are escaped, except line breaks and tabs with `--full`. Use `step content` to read
the exact bytes.

A repeated request can add a response without adding a request. If any content is
missing or damaged, the command prints the error, leaves stdout empty, and exits
with code 1.

## Inspect a turn's opening context

A turn can open with a question, tool call, or tool result recalled from an
earlier turn. Copy the full turn ID from `turn list` to see those occurrences
in their recorded order.

```sh
target/debug/threadline --store ./conversation turn list --kind work --status completed
target/debug/threadline --store ./conversation turn context --turn-id 00000000-044c-702f-a1a9-5b801bd3dd06
```

Each line gives the position, step kind, target step reference, and provenance,
separated by tabs. The provenance `recalled` applies to the entry in the opening
context. Copy the third field to read the original step's verified bytes.

```sh
target/debug/threadline --store ./conversation step content '$ToolResult:00000000-044c-7a7d-bb6c-c74924dc0c42:df48d6b24845514f1fcb2584e684ab76350cba1416c45122b728a33348162962'
```

An opening context with zero entries succeeds with empty output. An unknown
turn ID or a turn missing its opening context exits with code 1 and a diagnostic.

## Read the system prompt and tools at turn opening

List a completed work turn, then copy its first field into `--turn-id`.

```sh
target/debug/threadline --store ./conversation turn list --kind work --status completed --limit 1
target/debug/threadline --store ./conversation turn sections --turn-id 00000000-0834-702f-a1a9-5b801bd3dd06
```

Each line gives the position, kind, and content reference of a section attached
to the opening context, separated by tabs. Sections appear in position order,
with ties ordered by section ID. A dash marks a section with no recorded hash.
A turn whose opening context has no sections produces empty output.

Copy the third field of a content-bearing row into `section content`. Keep the
reference in single quotes. For example, to extract a recorded system prompt:

```sh
target/debug/threadline --store ./conversation section content '$SystemPrompt:00000000-0834-76c6-a394-579ae441c25d:8ae405a9bdad982aabc22f31d4700a6ae14f0dc5a3336b621027b15ebef7e833'
```

The command writes the verified bytes exactly as stored, including any final
newline. A lookup or integrity error leaves stdout empty and exits with code 1.
