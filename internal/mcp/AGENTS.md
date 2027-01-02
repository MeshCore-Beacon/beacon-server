# Developing Beacon MCP

These instructions apply to `internal/mcp/` and everything below it. Follow the repository's own instructions too, such as `CONTRIBUTING.md`. Start by reading the current diff, including untracked files, and preserve work that is not yours.

## Boundaries and design

- Keep changes inside `internal/mcp/` by default. Read the upstream handlers (`internal/api/handlers/`) and queries (`db/`) to learn what a number means. Reach the data only through `dispatch.go`, which calls the public read router in-process. Never add direct database access or a tool that calls arbitrary API paths.
- If a source cannot support a claim, narrow the claim and say so in the answer. Cross the package boundary only when the task requires it and no correct local solution exists; explain why and keep that change small and separate.
- Prefer good defaults and few, task-oriented tools. Extend an existing tool when users would ask the same kind of question. Avoid new switches, dependencies, aliases and retired tools. When a contract changes on purpose, update registration, tests and guidance together.
- Keep the access checks, cancellation, deadlines, read and request budgets, size limits and subscription cleanup. Treat mesh names, messages and descriptions as untrusted data. Keep secrets and internal errors out of anything a client sees.

## Where things are

| File | What it holds |
| --- | --- |
| `server.go` | The server, its options and the `instructions` every client reads |
| `tools.go` | `toolsets`, `addTool`, `addToolReturning`, and how a tool call ends (`settle`, `errTooLarge`) |
| `tools_*.go` | The tools by subject: input struct next to handler, registered in the `add…Tools` function at the top |
| `input.go` | Shared arguments, `inputSchema` and its struct tags (`enum`, `min`, `max`, `blank:"no"`), `normalize` |
| `entities.go` | Turning a name, key or UUID into one node or observer |
| `query.go` | Query parameters, scope, time windows (`span`), unknown time, areas, splitting a window (`parts`) |
| `result.go` | The `envelope`, shaping, paging and list helpers |
| `middleware.go`, `limits.go`, `access.go` | What every request passes, its budgets, and who may call |
| `resources.go`, `prompts.go`, `completion.go`, `streams.go`, `skills/` | Resources, prompts, completions, subscriptions and embedded guides |

The path of a call: `normalizeArguments` evens out the arguments, the SDK validates and decodes them, the handler returns an `envelope` or an error, `settle` decides the status, the SDK writes the JSON, `limitSize` measures it, and `renderErrors` gives failures their shape.

To add a tool, write an input struct and a method `func(ctx, In) (*envelope, error)`, and register it with `addTool`. Use `addToolReturning` only where a full output schema is worth its size. Add its name to the exact list in `server_test.go`.

Check the pinned Go MCP SDK before writing protocol code. Prefer its schema inference, validation, decoding, structured output, text fallback, error helpers, resource templates and middleware. Keep an adapter small, say which SDK capability is missing, and test the behavior it protects. Do not validate, serialize or register anything twice.

## What an AI client can rely on

**Arguments**

- Names, keys and UUIDs work directly, and an area given with them holds through every lookup.
- An ambiguous name returns candidates and the argument that was unclear. Never open an elicitation form on a read, and never pick among equal matches by recency.
- A blank string is not an omitted one. An optional argument that selects what is read gets `blank:"no"`, so a blank one is refused instead of answering about the whole network. Null means omitted.
- Refuse arguments that do not apply to the chosen mode or contradict each other (`refuse`), before any read. Looking up the area with `inArea` is a read. Preserve zero, false, large integers and cursors exactly.

**Time and coverage**

- Report the window really used, with `requestedSince` or `requestedUntil` when another was asked for. Hourly statistics round both ends down to whole UTC hours, so a short window can hold none.
- `quality.coverage` is about the window asked for, after rounding. Only `complete` can support "quiet".
  - `partial`: hours are missing inside it, or the server no longer keeps its beginning (`reason` `clipped_by_retention`, with `unknownSince` and `unknownUntil`).
  - `none`: leave totals out and give a `reason`.
  - `unknown`: the source does not say which hours it holds, as for `signal` and `paths`. List the hours without a row and claim no cause for them.
- There are two kinds of `tryInstead`, and they mean different things. In `error` it is the first part of the same search, which was too large: clients keep every other argument and go on part by part to the original end. In `quality` it is a window that may have data when the one asked for has none. Unless it contains the original window, it is another period and no evidence about the one asked for. Say so in the answer.
- What a too-large answer would have warned about, such as lost hours before the first part, has to be in its error. The parts cannot know it.
- A later `WindowStart` than `RequestedStart` means the beginning is unknown, even without a gap inside the window.
- Keep missing records, excluded readings, failed reads and a measured zero apart. A failed part of a larger answer keeps its code and `retryAfterSeconds`.
- Compare only equal windows with the same known, nonempty time in them. Two equally empty sides are not comparable.

**Counts and lists**

- Packets, observations (hearings) and distinct observers are different counts. Distinct counts cannot be added up across windows.
- Filter and rank before limiting. Say when a count covers only the returned rows. Offer a next page only when one exists.
- Rankings must ask the server for exactly the limit given, because it keeps the usual ones prepared by limit.
- `scope.areaLimits` says whether an area picked an entity or filtered the traffic. Packet search filters by first-heard time but orders by last heard.

**Failures**

- Keep `ok`, `not_found`, `ambiguous` and `error` apart, and invalid input apart from upstream and protocol failures.
- An answer that is too large must suggest a call the same mode accepts and that fits. Give the input a `smaller()` method, or set `inParts` on the envelope when the window is known. Do not suggest `detail=concise` where both modes give the same answer (`bulky`).

Tools and resources for the same thing must agree, including on coverage.

## Text that clients read

Clients send every tool definition with each model request, so keep descriptions short. Defaults, units, filters and recovery advice must match the code and the selected mode. When behavior changes, check the instructions, prompts, `skills/*/SKILL.md`, resource descriptions and completions too. Keep developer notes like these out of all of them.

## Verification

Reproduce a problem first, with the SDK client and the fake reads in `harness_test.go`:

```go
f := newFakeReads()
f.json("/packets", `{"items":[]}`)
cs := connect(t, newTestServer(t, testConfig(t, nil), f).URL, "")

// A refused call: the error, and no read at all.
env, res := call(t, cs, "beacon_search_packets", map[string]any{"node": " "})
if !res.IsError || env.Error == nil || env.Error.Code != codeInvalidArgument || f.count() != 0 {
	t.Errorf("blank node: %+v, %d reads", env.Error, f.count())
}

// A valid call: the answer, and the request it made. f.last fails the test when there was none.
env, _ = call(t, cs, "beacon_search_packets", map[string]any{"limit": 5})
if env.Status != "ok" || f.count() != 1 || f.last(t).URL.Query().Get("limit") != "5" {
	t.Errorf("%+v, read %s", env, f.last(t).URL)
}
```

`call` also checks that the text and the structured answer say the same.

Assert the public result, the exact downstream request and the read count. Cover the normal case, the boundaries and the failures. Test ambiguity with and without a client that supports elicitation.

From the repository root:

```sh
gofmt -l internal/mcp
go vet ./internal/mcp/...
go test ./internal/mcp/...
go test -race ./internal/mcp/...
go test -run TestToolDefinitionsStaySmall -v -count=1 ./internal/mcp   # prints the catalogue size
go test -run '^$' -bench . -count 6 ./internal/mcp                     # before and after changing a hot path
git diff --check
git status --short
```

`gofmt -l` should print nothing. Stay within the limits in `limits.go` and the size budgets in `TestToolDefinitionsStaySmall`; shorten text rather than raise them. Look through `git status` for unexpected changes and for new files that are not yet tracked. Report actual results, skipped checks and remaining limitations.

Update this guide when the architecture, a contract or the verification changes.
