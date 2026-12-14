# Filesystem Toolset

## Scope

- Typed tools over the sandbox's disk; text only
- Stateless: no handles; reads Command Toolset's persisted cwd, held in the Session under `"cwd"`, never changes it
- Offered with Command Toolset; the agent's tool list carries both
- Out of scope: moving files in or out of the sandbox

## Ontology

- **Text:** UTF-8 with no NUL across the whole file; `read` and `edit` refuse anything else, and `search` skips what `grep -I` skips
- **Line:** text's coordinate, 1-based
- Disk state: shared with Command and Terminal; any of them may change a file between calls

## Toolset

Notation, shared by the sandbox toolsets:

- `name(param: type, optional?: type) -> {field: type}`
- `a|b`: one of; `T[]`: list; `map`: string to string
- `Path`: string; relative resolves against the persisted cwd, absolute as given
- Class: `read` (no effect), `write` (changes disk)

### read

```
read(path: Path, offset?: int, limit?: int) -> {output: string, path: Path, lines: {first, last, total}, truncated: bool}
```

- **What:** bring a run of a text file's lines into context
- **Class:** read
- **Underlying:** one `exec`: check the file is text, count the lines, `sed -n` over the run
- **Axes:**
  - whole lines from `offset` (default 1) for `limit` lines (default all), within the text ceiling; a lone line past it is cut, marked; an empty file reads empty
  - no line numbers in `output`
  - not text: refused, naming `run`

### list

```
list(path?: Path, depth?: int, glob?: string) -> {output: string, path: Path, entries: int, truncated: bool}
```

- **What:** a directory's entries
- **Class:** read
- **Underlying:** one `exec` of `find`
- **Axes:**
  - `path`: a directory, or a file listed as its one entry
  - `depth`: default 1
  - `glob`: matched against the entry's name
  - line per entry: type, size, path relative to `path`; links show their target, unfollowed
  - prune set: named in the status line past depth 1
  - past the text ceiling: entries cut, total kept, a narrower call named, or `glob` at depth 1

### search

```
search(pattern: string, path?: Path, glob?: string, literal?: bool, ignore_case?: bool, context?: int) -> {output: string, matches: int, files: int, truncated: bool}
```

- **What:** lines matching a pattern under a path
- **Class:** read
- **Underlying:** one `exec`: `grep -rHI` counts matches per file, then `grep -nHI` prints them over those files in byte order; `-P`, or `-F` when `literal`; the prune set as `--exclude-dir`, a directory `path` given a trailing slash so it is not excluded; `glob` as `--include`
- **Axes:**
  - `path`: a file or a directory
  - `context`: lines around each match
  - line per match: `path:line:text`, its `line` the `offset` for `read`; context lines `path-line-text`; text cut at the search line ceiling
  - past the text ceiling: counts per file in place of lines, a search of the first file named, or the pattern within one file
  - no match: an empty result, not an error

### write

```
write(path: Path, content: string) -> {output: string, path: Path, bytes: int, created: bool}
```

- **What:** create or replace a whole file
- **Class:** write
- **Underlying:** one `exec`: `mkdir -p` the parent, `cat >` the path from stdin
- **Axes:**
  - replaced in place: mode, owner and links kept; not crash-atomic; last writer wins

### edit

```
edit(path: Path, old: string, new: string, all?: bool) -> {output: string, path: Path, replaced: int}
```

- **What:** replace exact text in a text file
- **Class:** write
- **Underlying:** `exec`s read the file in ranges under execd's 1 MiB buffer; matching and replacement handler-side; a last `exec` writes it only if its hash is unchanged
- **Axes:**
  - match: byte-exact
  - `all`: every match replaced
  - no match: error naming each whitespace-insensitive match's line, if any
  - several matches without `all`: error naming each match's line
  - empty `old`, or `old` equal to `new`: error
  - `output`: a unified diff of the change, within the text ceiling

## Conventions

- Path: an omitted `path` is the persisted cwd; results echo the absolute path
- Status line: final text line of every result; carries range or count, truncation, and names the continuing call
- Ordering: paths in byte order, then line
- Prune set: `.git`, `node_modules`, `.venv`, `__pycache__`; `list` and `search` enter none below `path`, but serve a `path` that is or lies in one
- Ceilings, constants not config: 32 KiB of text per result, as Command's output; 512 bytes per search line
- Errors: typed; the message names the fix:

| Code | When |
|---|---|
| `NOT_FOUND` | no such path |
| `FAILED_PRECONDITION` | a directory read or written, an unreadable, unwritable or non-text file, a file changed under `edit`, no match, several matches |
| `OUT_OF_RANGE` | `offset` past the last line |
| `INVALID_ARGUMENT` | arguments that change nothing, or a `pattern` that is not PCRE |
| `INTERNAL` | a process that ends unexpectedly; the fix is to call again |

## Orchestration

- One activity per tool
- `write` idempotent; `edit` not: before writing, it records its result and the hash it will write in heartbeat details; a retry finding the file at that hash reports the recorded result
- Each `exec` keyed per activity and step

## Possible Additions

- Images and PDF pages into the model
- Several edits in one call
- An expected-hash precondition on `write` and `edit`
- Typed move, copy and delete
- Gating tools by class under a read lease

## Bottom Interface

```
exec(argv: string[], cwd: Path, stdin?: bytes) -> {stdout: bytes, exit: int}
```

- One-shot: Command's `spawn`, any stdin in `write`s under execd's 4 MiB request, the last with `eof`, then `read` drained to the end
- Spawned with no `holder`: Command's `processes` never lists one
- Each `exec` holds one of execd's 64 records until forgotten, so Filesystem calls forget ended `run` processes sooner
- execd merges stderr into stdout: scripts discard stderr and fail by exit code
- Output under execd's 1 MiB buffer
- Image assumptions: GNU coreutils, findutils, sed, grep with `-P`; a UTF-8 locale

## Packaging

- Plain Go interface first
