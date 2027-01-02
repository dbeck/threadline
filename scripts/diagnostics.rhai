// Diagnostics: shows the traffic while the proxy forwards it.
//
// It reports what passed through the proxy: request bodies, tool results,
// response streams, upstream responses, completions, tool calls, and
// exchange totals.
//
// `this` is the script's state map: it persists for the lifetime of the
// script. `e` is the event map, with a `type` field and the fields of that
// event type.

// Shorten text to a maximum number of characters.
fn truncate(text, max) {
    if text.len <= max {
        text
    } else {
        text.sub_string(0..max) + "..."
    }
}

// Escape the characters that would break a log line.
fn one_line(text) {
    let out = text;
    out.replace("\r\n", "\\n");
    out.replace("\n", "\\n");
    out.replace("\t", " ");
    out
}

// Describe a tool result.
fn result_line(name, id, content) {
    if type_of(content) == "string" {
        `tool result ${name} (${id}): ${content.len} chars: ${truncate(one_line(content), 200)}`
    } else {
        `tool result ${name} (${id}): non-text content (${type_of(content)})`
    }
}

// Log the tool results a request carries.
//
// The harness resends the whole conversation with every request, so the
// same result appears again and again. Each line is therefore logged only
// once. An ID alone does not identify a result, because providers can use
// it again in another conversation.
//
// The maps are copies: a helper cannot reach the script's state, so the
// caller writes the updated maps back.
fn scan_tool_results(body, tools, logged) {
    let parsed = ();
    try {
        parsed = parse_json(body);
    } catch {
        // The body is not JSON; there is nothing to report.
    }
    if type_of(parsed) != "map" { return [tools, logged]; }
    if type_of(parsed.messages) != "array" { return [tools, logged]; }

    for m in parsed.messages {
        let role = m.role ?? "";
        if role == "assistant" {
            // Learn the names of the calls the model made.
            if type_of(m.tool_calls) == "array" {
                for tc in m.tool_calls {
                    let id = tc.id ?? "";
                    if id != "" && type_of(tc.function) == "map" {
                        tools[id] = tc.function.name ?? "?";
                    }
                }
            }
        } else if role == "user" && type_of(m.content) == "array" {
            for block in m.content {
                if block.type == "tool_result" {
                    let id = block.tool_use_id ?? "";
                    let name = tools[id] ?? "?";
                    let content = block.content ?? "";
                    let line = result_line(name, id, content);
                    if logged[line] == () {
                        logged[line] = true;
                        log("info", line);
                    }
                }
            }
        } else if role == "tool" || role == "function" {
            let id = m.tool_call_id ?? "";
            let name = if id != "" { tools[id] ?? m.name ?? "?" } else { m.name ?? "?" };
            let content = m.content ?? "";
            let line = result_line(name, id, content);
            if logged[line] == () {
                logged[line] = true;
                log("info", line);
            }
        }
    }

    [tools, logged]
}

fn on_event(e) {
    switch e.type {
        "exchange_started" => {
            this[e.exchange_id] = #{ started_ms: e.emitted_at_ms };
            log("debug", `exchange started ${e.method} ${e.path}`);
        }
        "request_complete" => {
            let view = if e.body_issue == () { window_view(e.body, 0) } else { `body not shown: ${e.body_issue}` };
            log("info", `request ${e.method} ${e.path}: ${e.body_bytes} bytes, complete=${e.complete}, ${view}`);
            let scanned = scan_tool_results(e.body, this.tools ?? #{}, this.logged_results ?? #{});
            this.tools = scanned[0];
            this.logged_results = scanned[1];
        }
        "upstream_responded" => {
            let started = this[e.exchange_id].started_ms;
            let latency = e.emitted_at_ms - started;
            log("info", `upstream response ${e.method} ${e.path} status=${e.status} streaming=${e.streaming} latency=${latency}ms`);
        }
        "response_chunk" => {
            let exchange = this[e.exchange_id];
            let count = (exchange[e.stream] ?? 0) + 1;
            exchange[e.stream] = count;
            this[e.exchange_id] = exchange;

            let view = window_view(e.assembled, e.assembled.bytes - e.piece.bytes);
            if view != "" {
                if count == 1 {
                    log("info", `${e.stream}: ${view}`);
                // A progress line every 25 chunks.
                } else if count % 25 == 0 {
                    log("info", `${e.stream}: +${e.piece.bytes} bytes (${e.assembled.bytes} total) ${view}`);
                }
            }
        }
        "response_block" => {
            if e.kind == "ProviderToolCall" {
                log("info", `provider tool call ${e.name ?? e.provider_type}(${truncate(e.content, 200)})`);
            } else if e.kind == "ProviderToolResult" {
                log("info", `provider tool result ${e.provider_type}: ${truncate(one_line(e.content), 200)}`);
            } else if e.kind != "ToolCall" && e.kind != "Prose" && e.kind != "Thinking" && e.kind != "InlineThinking" {
                log("info", `${e.kind} ${e.provider_type}: ${truncate(one_line(e.content), 200)}`);
            }
        }
        "tool_call" => {
            let tools = this.tools ?? #{};
            tools[e.id] = e.name;
            this.tools = tools;
            log("info", `tool call ${e.name}(${truncate(e.arguments, 200)})`);
        }
        "response_complete" => {
            log("info", `response complete ${e.method} ${e.path}: content=${e.content.len} chars, thinking=${e.thinking.len} chars, ${e.res_bytes} bytes, finish_reason=${e.finish_reason}, response=${e.response_id}, outcome=${e.outcome}`);
            if e.prompt_tokens != () {
                let cache_write = if e.cache_write_tokens != () { ` cache_write=${e.cache_write_tokens}` } else { "" };
                log("info", `usage: prompt=${e.prompt_tokens} completion=${e.completion_tokens} reasoning=${e.reasoning_tokens} cached=${e.cached_tokens}${cache_write} total=${e.total_tokens}`);
            }
            if e.thinking != "" {
                log("info", `--- thinking ---\n${e.thinking}`);
            }
            if e.content != "" {
                log("info", `--- content ---\n${e.content}`);
            }
        }
        "exchange_finished" => {
            let started = this[e.exchange_id].started_ms;
            let latency = e.emitted_at_ms - started;
            this.remove(e.exchange_id);
            log("info", `exchange finished ${e.method} ${e.path}: ${e.res_bytes} bytes, total=${latency}ms`);
        }
        "upstream_failed" =>
            log("warn", `upstream failed ${e.method} ${e.path}: ${e.error}`),
        _ => ()
    }
}
