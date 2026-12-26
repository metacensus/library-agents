# Filesystem Toolset

## Scope

- Typed tools over the sandbox's disk: text, and images and PDF pages into the model; edits stay text-only
- Stateless: no handles; reads Command Toolset's persisted cwd from the Session's `"cwd"`, never changes it
- Offered with Command Toolset; the agent's tool list carries both
- Out of scope: moving files in or out of the sandbox, which Data Toolset does (`data-toolset.md`); capturing a screen

## Ontology

- **Text:** UTF-8 with no NUL across the whole file; `read` and `edit` refuse anything else, and `search` skips what `grep -I` skips
- **Line:** text's coordinate, 1-based
- **Image:** a file whose head is PNG, JPEG, GIF or WebP; `read` brings it into the model's context as pixels, scaled to the model's limits
- **Page:** a PDF's coordinate, 1-based; `read` renders one page as an Image
- Disk state: shared with Command and Terminal; any of them may change a file between calls

## Toolset

Notation, shared by the sandbox toolsets:

- `name(param: type, optional?: type) -> {field: type}`
- `a|b`: one of; `T[]`: list; `map`: string to string
- `Path`: string; relative resolves against the persisted cwd, absolute as given
- Class: `read` (no effect), `write` (changes disk)

### read

```
read(path: Path, offset?: int, limit?: int, page?: int) -> {output: string, path: Path, kind: text|image|pdf, lines: {first, last, total}, image: {mediaType, width, height, data}, pages: int, truncated: bool}
```

- **What:** bring a run of a text file's lines, an image, or a PDF page into context
- **Class:** read
- **Underlying:** one `exec` reads the file's head to judge its kind; then
  - text: one `exec`: check the file is text, count the lines, `sed -n` over the run
  - image: `exec`s read the file in ranges under execd's 1 MiB buffer; the sidecar scales it, so a 3 MiB PNG over the pixel limits is read whole and returned scaled down
  - PDF: `pdfinfo` gives the page count, `pdftoppm -f N -l N -png` renders page N, the PNG kept in a temporary file the `exec`s read in ranges and then remove; the sidecar scales it
- **Axes:**
  - the kind is judged from the file's head: PNG, JPEG, GIF and WebP signatures are images, `%PDF-` a PDF, and what else is UTF-8 without NUL is text
  - text: whole lines from `offset` (default 1) for `limit` lines (default all), within the text ceiling; a lone line past it is cut, marked; an empty file reads empty
  - no line numbers in `output`
  - neither text, image nor PDF: refused, naming `run`
  - `page` is a PDF's and `offset` and `limit` a text file's: either on another kind is `INVALID_ARGUMENT`
  - a PDF without `page` is refused, naming the page count and `run` with `pdftotext` for its text
  - every image is scaled to the model's limits, the caller's `ReadInput.imageLimits`; an image within them is returned as is
  - an image or page result: `output` is the status line alone, `lines` unset, `truncated` false; `pages` is a PDF's page count, zero for the rest; a page's status line ends with the next page's call, `; next: read(path: "/w/d.pdf", page: 4)`, unless it is the last
  - every image is scaled to fit `ReadInput.imageBudgetLeft`, what the caller's context has left of `imageBudget`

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
- Ceilings, constants not config: 32 KiB of text per result, as Command's output; 512 bytes per search line; `imageBudget`, 491,520 bytes (480 KiB) of base64, 368,640 raw, for every image one context holds, across continue-as-new; `minBudgetEdge`, 512 pixels, the shortest long edge an image is scaled to for the budget; 32 MiB per image file, and 64 megapixels per image, judged from its header before it is decoded
- Image formats: the head judges PNG (`89 50 4E 47 0D 0A 1A 0A`), JPEG (`FF D8 FF`), GIF (`GIF87a` or `GIF89a`) and WebP (`RIFF`, then `WEBP` at byte 8), with media types `image/png`, `image/jpeg`, `image/gif` and `image/webp`; a PDF begins `%PDF-`
- Image limits: `ReadInput.imageLimits` holds a long edge in pixels and visual tokens, `ceil(width/28) x ceil(height/28)`; a zero field is the standard tier's, 1,568 for each; the high-resolution tier is 2,576 and 4,784, which the Agent's provider supplies for its model
- Scaling: an image over either limit is scaled, aspect kept, by the largest factor at which both limits hold, each edge floored to whole pixels, and re-encoded as PNG, a GIF scaled to its first frame; an image within them keeps its bytes and format, and reports its own size. After scaling, an image whose base64 would pass `ReadInput.imageBudgetLeft` is scaled further, aspect kept, to the largest size whose PNG's base64 fits it, so no payload past the budget reaches the Agent and a page read after figures arrives smaller, not refused. One that would fit only with its long edge under `minBudgetEdge` is refused; an image whose own long edge is shorter is never scaled for the budget, and is refused if it does not fit at its own size. A zero `imageBudgetLeft`, or one past `imageBudget`, is `imageBudget`. A 1075x1520 page scales to 924x1307
- Image status line: `[image image/png 924x1307, scaled from 1075x1520, 183204 bytes]`; unscaled, `[image image/png 640x480, 18432 bytes]`; a PDF page, `[page 3 of 12; image image/png 924x1307, scaled from 1075x1520, 183204 bytes; next: read(path: "/w/d.pdf", page: 4)]`, the size scaled from the render's; `bytes` is the image's own, not base64
- Budget: the Agent counts the base64 length, `4 * ceil(bytes/3)`, of each image in its context, what its transcript holds included, and passes `imageBudget` less that total as `ReadInput.imageBudgetLeft`. A context holding the whole budget is refused before the sidecar's call, with `image budget exceeded: this context holds H of 491520 base64 bytes of images; read the text with run instead (pdftotext for a PDF)`; a result that would still bring the total past `imageBudget` is replaced by `image budget exceeded: this context holds H of 491520 base64 bytes of images and this one adds N; read the text with run instead (pdftotext for a PDF)`, with H and N filled. The sidecar's own refusal is `<path>: it fits the L base64 bytes of images this context has left at no size with a long edge of E pixels or more; read the text with run instead (pdftotext for a PDF)`, E being `minBudgetEdge` or the image's own long edge where shorter. Each is `FAILED_PRECONDITION` and reaches the model as `ToolOutput.error = true` with the message in `output`. No result reports what is left of the budget
- PDF refusals, in this order, each message naming the fix: Poppler missing, `FAILED_PRECONDITION`, `reading a PDF page needs pdftoppm and pdfinfo, which this sandbox lacks`; no `page`, `FAILED_PRECONDITION`, `<path> has 12 pages; call read with page 1 to 12, or run pdftotext for its text`; `page` past the last, `OUT_OF_RANGE`, `page 13 is past the last of 12 pages`
- Errors: typed; the message names the fix:

| Code | When |
|---|---|
| `NOT_FOUND` | no such path |
| `FAILED_PRECONDITION` | a directory read or written, an unreadable, unwritable or non-text file, a file changed under `edit`, no match, several matches; a PDF page read with `pdftoppm` or `pdfinfo` missing, or without `page`; an image file over 32 MiB or 64 megapixels, one that cannot be decoded, one that fits what the context has left of `imageBudget` only under `minBudgetEdge` or its own long edge, or one that would take the context's images past `imageBudget` |
| `OUT_OF_RANGE` | `offset` past the last line; `page` past the last page |
| `INVALID_ARGUMENT` | arguments that change nothing, or a `pattern` that is not PCRE |
| `INTERNAL` | a process that ends unexpectedly; the fix is to call again |

## Orchestration

- One activity per tool
- `write` idempotent; `edit` not: before writing, it records its result and the hash it will write in heartbeat details; a retry finding the file at that hash reports the recorded result
- Each `exec` keyed per activity and step

## Possible Additions

- A store for the agent's context, which lifts `imageBudget`, so a page is read at the full size its model takes in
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
- Image assumptions: GNU coreutils, findutils, sed, grep with `-P`; a UTF-8 locale; Poppler's `pdftoppm` and `pdfinfo`, which only a PDF page read needs

## Packaging

- Plain Go interface first
