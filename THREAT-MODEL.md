# Threat model

This file lists what the Tailpipe plugin SDK protects, where it meets input it does not control, and the control it relies on at each of those boundaries. Where a boundary has no control in the SDK, it says so under [Known limits](#known-limits).

The SDK is a Go library. It runs inside a plugin process that the Tailpipe CLI starts, so most of its trust decisions are inherited from how the CLI runs that process. Reviewers and the periodic security audit should read this file before judging a change that touches a boundary below, and update it in the same change when a boundary or control moves.

## Assets

- **The user's cloud credentials.** They sit in the source and connection config the user writes (HCL) and reach the plugin in the `InitSource` request, and in `CollectRequest.connection_data` for every table plugin. A leak costs the user access to their cloud account.
- **Collected log data.** Audit and access logs pass through the plugin on the way to the CLI. They can hold personal data and secrets that were written into logs by other systems.
- **Files on disk.** Downloaded artifacts and the files built from them live under the collection temp dir (`CollectionTempDir`, with `artifacts/` and `source/` below it). The collection state file lives at the state path the CLI gives the plugin. Corrupting a state file changes what a later collection fetches; reading the temp dir reads the user's logs.
- **The integrity of the released SDK.** Every plugin links it, so a bad release reaches every plugin author and every Tailpipe user.

## Who is trusted

- **The Tailpipe CLI** is the only caller of the plugin's gRPC server and the author of the paths, execution ids and reattach details it sends. The SDK treats it as trusted.
- **An installed plugin** is code the user chose to install and runs with the user's own rights. The SDK does not sandbox a plugin, and a plugin can do anything the user can.
- **The user's own config** (source, connection and format blocks) is trusted as the user's own words, but it is not checked for hostile text, because a user can already run any plugin.
- **The contents of an artifact** (a log file a source downloaded) are not trusted. They come from a cloud bucket, an API or a file share that other parties can write to.

## Boundaries and controls

### 1. The CLI to the plugin's gRPC server

`plugin.Serve` starts the server through HashiCorp go-plugin (`plugin/plugin_server.go`, `grpc/shared/`).

- **Control:** go-plugin's handshake (`TAILPIPE_PLUGIN` magic cookie, protocol version 1) so a plugin binary run by hand exits instead of serving. The listener is go-plugin's default: a local Unix socket on macOS and Linux, a loopback TCP port on Windows. Nothing listens on a routable address. The server does not check who connects: it is a plain gRPC server on that listener, so it answers any process that can reach the socket.
- **Not provided:** mutual TLS (`AutoMTLS` is off), and per-call authentication. Any process that can open the socket as the same user can call every method (`Collect`, `InitSource`, `SaveCollectionState`, `UpdateCollectionState`, and the rest). The control is that the socket belongs to the user and the CLI is the only intended caller. A process already running as the same user can do all of this without the SDK.
- **Request checks:** `CollectRequest.Validate` rejects an empty execution id. Other requests are passed to the plugin as received; the CLI is trusted to send sound paths and ids.
- The debug listener behind `TAILPIPE_PPROF` binds to `localhost` on a random port and is off unless the variable is set. `TAILPIPE_DEBUG` only delays startup.

### 2. A plugin reading from a source plugin by reattach

A table plugin can take its rows from another plugin that serves a source. The CLI passes a `SourcePluginReattach` (network, address, pid, protocol) and `PluginSourceWrapper` dials it (`grpc/plugin_client.go`, `artifact_source/plugin_source_wrapper.go`).

- **Control:** the reattach details come from the CLI, which started the source plugin, and the client is configured for the gRPC protocol and the same handshake. On a reattach, go-plugin (v1.6.1) takes the protocol from the reattach details and skips the handshake and the allowed-protocol check, so the CLI's details are what is trusted, not anything the SDK verifies. The wrapper stops reading when the stream ends or errors, and it kills the source plugin on `Close`.
- **Trust given:** the events the source plugin streams back, and the artifact paths in them (`LocalName`), are trusted as coming from an installed plugin. The wrapper does not check that a path lies under the collection temp dir, and it does not validate event contents beyond converting them from the proto form. A nil event is reported as an error, and the reader stops, so `Collect` waits for a completion event that never arrives and hangs.
- A source plugin that is malicious or compromised can therefore name any file the user can read as an artifact. The control is that the user installed it.

### 3. Artifact files read by the loaders

`artifact_loader/` reads gzip, zstd and zip artifacts, chosen by file extension. The whole-file loaders read the full decompressed content; the row loaders read it line by line with a `bufio.Scanner`. A line over its default limit, or a corrupt stream, stops row loading, and the loop does not check the scanner's error afterwards, so that artifact ends early with no error.

- **Control:** a loader opens only the path in the artifact info it is given. It never creates files from names inside an archive, so an archive entry name cannot write outside the temp dir. A zip with no entry, or more than one entry, is refused. A malformed archive returns an error that stops that artifact, not the collection (the row loaders, above, are the exception).
- **Not provided:** a limit on decompressed size. A loader reads a whole decompressed artifact into memory, so a small compressed file can use a large amount of memory. The size of what a source downloads is the only bound, and the temp dir size limit (below) counts files on disk, not memory. The row loaders are bounded by one line at a time.
- **Temp dir limit:** the collector polls the size of the `source/` folder under the temp dir (the JSONL the plugin writes, not the downloaded artifacts) against `TempDirMaxMb` and pauses the source when it is exceeded. It is off when `TempDirMaxMb` is 0, and a table that converts CSV or JSONL through the CLI writes nothing to `source/`, so it never trips there. It limits disk growth of what the plugin writes, and nothing else.

### 4. Format config placed in DuckDB read options

For CSV (`Delimited`) and JSONL formats the SDK builds a list of `name=value` strings, such as `delim=','` or `date_format='...'`, and sends them to the CLI in the raw-file chunk event (`formats/delimited.go`, `formats/jsonl.go`, `table/artifact_conversion_collector.go`). The CLI puts them in a DuckDB `read_csv` or `read_json` call.

- **Control:** the values come from the user's own format block, which the user also controls through the CLI, so this is the user configuring their own query. The SDK does not build or run the query. The CLI does, and it is the place that must treat each option as data.
- **Not provided:** the SDK does not escape a single quote in a string option, and does not check an option against an allowed set of values. A value with a quote can end the string early in the CLI's SQL. See [Known limits](#known-limits).
- Column names for the conversion schema are quoted by `quoteIdentifier`, which doubles any double quote. Column names are mostly written by the plugin author, but they can also come from the data: a schema inferred from the rows of an artifact, and a custom table's schema from the user's config (`table/custom_table_impl.go`). The field names inside a struct column type (`schema/column_schema.go`) are quoted without that escape, so text from the data or the config can reach DuckDB identifiers unescaped.

### 5. Collection state files

`collection_state/` saves progress as JSON at a path the CLI provides, so a later collection can skip what it already has.

- **Control:** the file is written by `SaveableCollectionState` under a mutex and read back at start. A file that does not parse as JSON returns an error instead of being used, and a file with no structure version is migrated as a legacy state. An empty state deletes the file.
- **Not provided:** the file is written with mode `0644`, and it carries no signature or checksum. Anyone who can write the user's state directory can make a collection skip or repeat data. The control is the permissions of the directory the CLI chose.
- The state holds times and artifact ids (which can include object names), not credentials.

### 6. What reaches logs

The SDK logs through `slog`. `logging.Initialize` sets a JSON handler on stderr, which the CLI collects into its plugin log file.

- **Control:** the default level is off. The log level is set by `TAILPIPE_LOG_LEVEL`. Each attribute value passes through the pipe-fittings sanitizer before it is written.
- **Not provided:** the sanitizer matches on a value's text, so it cannot redact what it does not see as text. The log message passes through the same handler, so it is checked against the sanitizer's patterns too, and that is all: a secret the patterns do not know is written. The SDK logs the HCL of a source config at info level when it initialises a source, and logs the HCL of any config (a connection config, which holds the user's credentials, included) at warn level when it fails to parse. That HCL is a byte slice, which the JSON handler writes base64-encoded, and the sanitizer does not match inside it, so the SDK has no control there. A failed row is logged at error level with the row in the message, so the row's data is only as safe as the patterns. A user who sets the level to debug or info, or who hits a config parse failure with logging on, should treat the log file as holding their data and credentials.

### 7. Release and CI trust

- **Control:** releases run through shared Shipyard workflows (`.github/workflows/shipyard-pr.yml` and `shipyard-release.yml`, which call `turbot/shipyard-workflows` at the `@v0` tag, which moves, rather than at a commit). Those two files are the same in every repo and must not be edited here. `.github/` changes need review by the release approvers named in `CODEOWNERS`. The Shipyard workflows set permissions to none at the top and grant them per job, and the test workflow asks for read-only contents. Merging the approved release PR makes the tag, and the tag is the publish. The release secrets (app key, Slack token, signing key and passphrase) are passed by name to the shared router workflow, never read in this repo's own steps.
- **Trust given:** the shared workflows are code that runs with those secrets. A change to them, or to what the `@v0` tag points at, is a change to who can publish the SDK, and the second needs no change in this repo.
- The test workflow (`test-pr.yml`) pins each third-party action to a commit.

### 8. Fleet agent settings

`.claude/` and `.cursor` hold settings and gate definitions that automated agents read and follow (`.claude/settings.json` runs hook scripts from the agent's own config folder; `.claude/fleet/gates.yml` says what an agent may run, and lists commands it must never run, such as `gh release` and `git tag`).

- **Control:** these are ordinary reviewed files. The agent settings are code that runs on a worker, so a change to them is read as a change to CI. The `never_run` list is a rule that `gates run` refuses and agents are told to follow. Nothing else enforces it (the hooks in `.claude/settings.json` guard hold labels and checkout scope only), so it is not a barrier against a release being cut by another route.
- **Trust given:** text in an issue, a PR or an artifact is data for an agent, and no file here treats it otherwise.

## Known limits

These are the places above where the SDK leaves a control to the CLI, the plugin author or the user. They are listed so a reviewer knows what is by design and what is open. Each is a candidate for its own issue.

1. No cap on decompressed artifact size in the gzip, zstd and zip loaders (boundary 3).
2. No escaping of single quotes in string options placed in DuckDB read options, and no allowed-value check (boundary 4).
3. No escaping of double quotes in the field names inside struct column types, which can come from data or config (boundary 4).
4. No mutual TLS, caller check or per-call authentication on the plugin socket, no handshake on reattach, and no path check on artifact paths a source plugin reports (boundaries 1 and 2).
5. Collection state files are world-readable and unsigned (boundary 5).
6. Config HCL (including a connection config that fails to parse, at warn level) and failed rows reach logs, where only the sanitizer's patterns stand between them and the file (boundary 6); the config bytes are not redacted at all.
7. A long line or corrupt stream ends row loading with no error (boundary 3).
8. The shared Shipyard workflows are called at a moving tag, and `never_run` is not enforced outside `gates run` (boundaries 7 and 8).

## Keeping this current

Change this file in the same PR that adds a gRPC method, a loader, a format option, a file the SDK writes, or something new in the logs, or that changes a workflow. A note here that no longer matches the code is worse than none, so when you find one, fix the file.
