# Threadline

The [`threadline-store` crate](crates/store/README.md) stores capture data
and retrieves it by SHA-256. Its README includes a runnable example and
describes the on-disk format.

Build and test the workspace with Rust 1.89 or later and a C compiler.

```sh
cargo build --workspace --locked
cargo test --workspace --locked
```

## Forward a route

Start the proxy with one listener address and one HTTP or HTTPS destination.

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

## Record OpenAI-compatible conversations

Give `record` one `--route PROTOCOL=LISTEN=URL` per model server. For example,
to record two local OpenAI-compatible servers in the same store, run

```sh
target/debug/threadline record --store ./conversation \
  --route 'openai=127.0.0.1:8787=http://127.0.0.1:11434' \
  --route 'openai=127.0.0.1:8790=http://127.0.0.1:8000'
```

In each route, `LISTEN` is the address where Threadline accepts requests
from your client. `URL` is the address of the model server that receives
those requests. Set your client's OpenAI base URL to select a route.

| Client base URL | Threadline listens on | Threadline forwards requests to |
| --- | --- | --- |
| `http://127.0.0.1:8787/v1` | Port 8787 | Model server on port 11434 |
| `http://127.0.0.1:8790/v1` | Port 8790 | Model server on port 8000 |

For example, Threadline forwards a request for `/v1/chat/completions`
on port 8787 to `http://127.0.0.1:11434/v1/chat/completions`. If one
model server becomes unavailable, the other route continues serving requests.

Once all listeners are ready, Threadline prints their addresses in
command-line order. Set the listener port to `0` to let the operating
system choose an available port.

Each listener can serve multiple conversations. A conversation can continue
on another listener, including between a tool call and its result. Clients
that share a session identifier can end up in the same conversation. Use
separate stores to isolate them. The store does not identify which server
handled a request.

The only supported protocol is `openai`. Everything after the second `=`
belongs to the destination URL, so a base path such as `/model=x:openai`
is forwarded intact. Both `proxy` and `proxy --store` take exactly one
`--route LISTEN=URL`.

Use an empty or missing directory for the first run. Reuse it to continue
recording after a restart. Only one writer can open a store at a time.
Keep a separate directory for raw captures made with `proxy --store`.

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

By default, `record` stores parsed conversations and exchange metadata.
Prompts, reasoning, tool arguments and results can contain sensitive data.
Add `--raw` once to retain transport events and the original bytes of both
bodies on **every route**, including compressed content and any credentials
in the body. Restarting without `--raw` leaves earlier raw data intact.
An interrupted transfer may leave only a prefix. Use the
[exchange commands](#inspect-raw-exchanges) with `--store ./conversation`
to inspect exchanges recorded with `--raw`.

### Other requests and capture issues

The recorder parses Chat Completions POSTs and accepts custom JSON endpoints
with a top-level `messages` field. Model discovery, embeddings, file uploads
and token counting leave metadata only unless raw capture is enabled.
The recorder keeps the connection ID, method, path without query, session
identity, User-Agent, SDK fingerprint and retry count. It also records
upload completeness, status, streaming flag, response content encoding,
provider and load-balancer request IDs, provider receive time, byte counts,
duration and any failure cause. Cookies and authorization headers are excluded.

Read `parsed_change.inputs_json` in `change_seq` order in
`./conversation/store.db` for exchange metadata. The `capture_issue` table
records parsing, attribution and recovery issues. Both tables identify the
exchange by `exchange_id`. Malformed chat bodies can leave an `unparsed` issue while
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

## Record raw exchanges

Use a new directory for the first capture. The same directory can be reopened
to append later exchanges.

```sh
target/debug/threadline --store ./capture proxy --route '127.0.0.1:8787=http://localhost:11434'
```

The writer records events in the SQLite `event` table and stores exact body
chunks by SHA-256, including compressed bytes and any sensitive data in the
body. For one exchange, order rows by `event_id` to recover observation
order. A recorded prefix without a terminal event has an unknown outcome.
Ctrl-C drains the writer before exit. A storage failure stops the proxy.

The request start records a connection ID shared by requests on the same
client socket. It can also include the User-Agent, SDK fingerprint, retry
count and the first nonempty session identifier from `session_id`,
`x-client-request-id`, `x-session-affinity` or `x-session-id`, in that order.
The response start can include provider and load-balancer request IDs and
the provider receive time. These identifiers can link requests across
connections. Query strings, cookies and authorization headers are excluded
from recorded metadata.

## Inspect raw exchanges

List the 20 newest exchanges in a raw capture. Use `--limit N` to change
the number of rows. You can run these commands while the proxy is recording.

```sh
target/debug/threadline --store ./capture exchange list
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
target/debug/threadline --store ./capture exchange show --exchange-id 01930000-0000-7000-8000-000000000001
target/debug/threadline --store ./capture exchange content --exchange-id 01930000-0000-7000-8000-000000000001 --direction response > response.bin
```

Add `--decode` to remove HTTP content encodings from either direction.
The reader supports `identity`, `gzip` (including `x-gzip` and concatenated
members), zlib-wrapped `deflate`, `br`, and `zstd`. It removes stacked
encodings in reverse order, including across repeated headers. Output can
still be binary.

```sh
target/debug/threadline --store ./capture exchange content --exchange-id 01930000-0000-7000-8000-000000000001 --direction response --decode > decoded.bin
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
target/debug/threadline --store ./capture store verify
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
target/debug/threadline --store ./capture step list
```

Copy one reference into `step content` to extract its verified bytes. Single
quotes preserve the dollar sign.

```sh
target/debug/threadline --store ./capture step content '$Prose:00000000-044c-7de3-a903-022c8be51523:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
```

The command opens the capture read-only and checks all three fields against
one recorded step. On success it writes the verified bytes to stdout exactly
as stored, including binary content. A lookup or integrity error leaves stdout
empty, prints the error on stderr, and exits with code 1. Usage errors exit
with code 2. New stores start with an empty step table. Putting a blob stores
its bytes without recording a step. SQLite may create `store.db-wal` and `store.db-shm`
when a reader opens a database configured for write-ahead logging.

## Follow a step back to its turn

Pass a reference from `step list` to `turn steps` to see the question, tool
activity, and other occurrences recorded in the same turn.

```sh
target/debug/threadline --store ./capture turn steps --from-step '$Prose:00000000-0000-7000-8000-000000000007:2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824'
```

Each line contains the sequence number, step kind, and content reference,
separated by tabs. A dash means the sequence or content reference is missing.
Steps appear in sequence order, with ties ordered by step ID and unnumbered
steps last. To read a tool result, copy its third field into `step content`.

```sh
target/debug/threadline --store ./capture step content '$ToolResult:00000000-0000-7000-8000-000000000006:a12b7cb43c9d9134b5bb1b35e9096b66775d9e92e7611d1cc92b02edd6782a87'
```

## List recorded turns

List the 20 most recently started turns across sessions. The second command
selects turns in which the model finished responding to the human's main task.

```sh
target/debug/threadline --store ./capture turn list
target/debug/threadline --store ./capture turn list --kind work --status completed
```

Each row gives the full turn ID, owning session ID, sequence number within
that session, turn kind, and lifecycle status, separated by tabs. Turns
with the same start time appear in ascending turn ID order. Both filters match
stored text exactly and apply before the limit. Use `--limit N` to request up
to N matches, where N is a positive integer.

An empty turn table or a filter with no matches produces empty output. A
capture missing the turn table produces an error.

Copy the full turn ID from the first field to read that turn's steps. To read
an answer, pass the content reference from its prose row to `step content`.
For example, the following commands open a listed turn and read its answer.

```sh
target/debug/threadline --store ./capture turn steps --turn-id 00000000-0834-702f-a1a9-5b801bd3dd06
target/debug/threadline --store ./capture step content '$Prose:00000000-0884-7b36-881d-d48af16858ed:a7c9985d46ca5719357525cc365641e45d6882fb66949d4c08989883f8148c8b'
```

A recorded turn with zero steps succeeds with empty output. An unknown turn ID
produces an error and exits with code 1.

## Inspect a turn's opening context

A turn can open with a question, tool call, or tool result recalled from an
earlier turn. Copy the full turn ID from `turn list` to see those occurrences
in their recorded order.

```sh
target/debug/threadline --store ./capture turn list --kind work --status completed
target/debug/threadline --store ./capture turn context --turn-id 00000000-044c-702f-a1a9-5b801bd3dd06
```

Each line gives the position, step kind, target step reference, and provenance,
separated by tabs. The provenance `recalled` applies to the entry in the opening
context. Copy the third field to read the original step's verified bytes.

```sh
target/debug/threadline --store ./capture step content '$ToolResult:00000000-044c-7a7d-bb6c-c74924dc0c42:df48d6b24845514f1fcb2584e684ab76350cba1416c45122b728a33348162962'
```

An opening context with zero entries succeeds with empty output. An unknown
turn ID or a turn missing its opening context exits with code 1 and a diagnostic.

## Read the system prompt and tools at turn opening

List a completed work turn, then copy its first field into `--turn-id`.

```sh
target/debug/threadline --store ./capture turn list --kind work --status completed --limit 1
target/debug/threadline --store ./capture turn sections --turn-id 00000000-0834-702f-a1a9-5b801bd3dd06
```

Each line gives the position, kind, and content reference of a section attached
to the opening context, separated by tabs. Sections appear in position order,
with ties ordered by section ID. A dash marks a section with no recorded hash.
A turn whose opening context has no sections produces empty output.

Copy the third field of a content-bearing row into `section content`. Keep the
reference in single quotes. For example, to extract a recorded system prompt:

```sh
target/debug/threadline --store ./capture section content '$SystemPrompt:00000000-0834-76c6-a394-579ae441c25d:8ae405a9bdad982aabc22f31d4700a6ae14f0dc5a3336b621027b15ebef7e833'
```

The command writes the verified bytes exactly as stored, including any final
newline. A lookup or integrity error leaves stdout empty and exits with code 1.
