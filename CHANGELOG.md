# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.0] - 2026-12-18

Moves to dbos-transact-java 1.1.1 ([1.1.0 release notes](https://github.com/dbos-inc/dbos-transact-java/releases/tag/1.1.0), [1.1.1 release notes](https://github.com/dbos-inc/dbos-transact-java/releases/tag/1.1.1)). It can run alongside 0.7 executors during a rolling upgrade, and is the required step before 0.9 (DBOS 1.2). Read "Upgrading from 0.7 (DBOS 1.0 → 1.1)" in the README before rolling it out.

### Added

- `dbos.core/enqueue-workflow!` — enqueue a workflow by name on a queue from a DBOS instance or a `DBOSClient` (`dbos.client/enqueue-workflow!` now delegates to it), with no reference to its fn and no need for it to be registered locally (another process, another application sharing the system database, or another DBOS SDK). Called from a workflow body, the enqueue is recorded as a parent step and the child id is derived from the parent's, so replay doesn't enqueue it twice. Missing queue throws `:dbos.core/missing-queue`. See "Enqueuing by name" in the README.
- Both `enqueue-workflow!` fns accept a String workflow name (no className) for workflows registered by non-Java SDKs. Java executors on DBOS 1.1 can't run those. Any other target throws `:dbos.core/invalid-workflow-target`.
- `:workflow/timeout` accepts `:none`, `:inherit` or a `Timeout` instance, besides a `Duration`.
- `:workflow/queue` accepts a `QueueName`.
- `->enqueue-options` `:queue` accepts a name string, a `Queue` or a `QueueName`, the same forms as `:workflow/queue`.
- `:workflow/application-name` (enqueue only) and `:application-name` on `->enqueue-options`, for targeting an application that shares the system database.
- `create-client`: `:application-name` (scope the client to one application's rows) and `:use-listen-notify?`.
- `dbos-config`: `:database-polling-concurrency` and `:notification-coalesce-interval`.
- `dbos.query/list-workflows` filters: `:application-names` and `:schedule-names`. Each takes one string or a collection, as do `:workflow-ids`, `:statuses` and `:executor-ids` now.
- `:application-name` and `:schedule-name` on status maps, `:application-name` on step and app-version maps.
- `dbos.constants/status-delayed` (`"DELAYED"`).
- The exported clj-kondo `:dbos-clj/step-body-violation` linter also flags `enqueue-workflow!` called from inside a step body.
- New exported clj-kondo linter `:dbos-clj/ignored-application-name` (warning): `:workflow/application-name` in an options map literal passed to `start-workflow!`, which silently ignores it. Only `enqueue-workflow!` honours the key.

### Changed

- Bump `dev.dbos/transact` 1.0.0 → 1.1.1. Don't pin it back to 1.1.0: 1.1.1 is what keeps transit payloads byte-for-byte through Conductor export/import between 1.1 and 1.2.
- DBOS 1.1 behaviour you may notice: system DB migrations go up to 112 (`transact-cli` is gone, use `dbosctl migrate`); the computed app version now includes the app name; recovery re-enqueues orphaned `PENDING` workflows for any executor; negative `:workflow/priority` and half-configured queue rate limits are rejected; registering a queue, schedule or version another application owns throws `DBOSApplicationNameConflictException`; step maps' `:serialization` is now set (e.g. `"transit_json_verbose"`) instead of nil; scheduled workflows always use the configured serializer.
- `DBOSClient` now defaults `useListenNotify` to false (before DBOS 1.1 it never took effect), and `create-client` checks the system DB schema version on connect.
- **Breaking:** `->enqueue-options` returns a `dev.dbos.transact.EnqueueOptions` instead of a `DBOSClient$EnqueueOptions`, and throws when `:queue` is missing (ex-info with `:error/type :dbos.core/invalid-options`).
- **Breaking:** status, step and app-version maps gained keys, so whole-map comparisons need updating.
- **Breaking:** `dbos.constants/in-progress-statuses` and `all-statuses` include `"DELAYED"`.
- The `EnqueueOptions` that `->enqueue-options` now returns reports `.timeout()` as a `Timeout`, where the legacy `DBOSClient$EnqueueOptions` reported a `Duration`. Only matters if you read it back from the options object (`StartWorkflowOptions.timeout()` already returned a `Timeout` in DBOS 1.0).

### Deprecated

- Passing a pre-built `DBOSClient$EnqueueOptions` to `enqueue-workflow!` with a `DBOSClient` — still accepted, but the class is deprecated in DBOS (removal in 2.0). Use `dev.dbos.transact.EnqueueOptions` or an options map.
- `dbos.query/list-workflows` `:status` (single string) — still works and merges into `:statuses`, which now takes a string or a collection. Prefer `:statuses`.
- DBOS 1.1 deprecates in-memory `Queue` registration. `:queues` keeps working; dbos-clj moves to data-driven queue maps in 0.9.0.

### Fixed

- `start-workflow!` given pre-built enqueue options throws an `ex-info` (`:dbos.core/invalid-options`) instead of a `ClassCastException`.
- `dbos.client/enqueue-workflow!` given a `StartWorkflowOptions` throws `:dbos.core/invalid-options` instead of a misleading missing-queue error.
- `dbos.constants` was missing the `DELAYED` status.
- An invalid `:workflow/timeout` value throws an `ex-info` instead of a `ClassCastException`.
- `->enqueue-options` (so `enqueue-workflow!`) given an explicit `:timeout` together with a `:deadline` throws `ex-info` with `:error/type :dbos.core/invalid-options`, instead of a raw `IllegalArgumentException` from DBOS. `:none` and `:inherit` still combine with a deadline. `start-workflow!` is unchanged.

## [0.7.0] - 2026-08-07

### Changed
- BREAKING: Renamed `:dbos.core/dev` -> `:dbos.core/passthrough` for inline execution of step bodies. Note: In theory this is a breaking change if you used `:dbos.core/dev` in your tests or dev code

## [0.6.0] - 2026-08-06

### Added

- REPL dev mode: pass the sentinel `:dbos.core/dev` instead of a live DBOS instance and workflow bodies just run — no Postgres, no `create`/`launch!`. Step bodies execute inline (step options still validated, `do-step!` still returns nil, failures throw immediately with no retries), `workflow-sleep` becomes a plain logged `Thread/sleep`, and `set-event!` only logs. See "REPL-driven development" in the README.
- An AI agent skill under `skills/dbos-clj-workflows/` — teaches coding assistants (Claude Code, ECA, ...) the durable-execution model, step rules and dispatch patterns for writing correct dbos-clj workflows. See the "AI agent skill" section in the README.

## [0.5.0] - 2026-07-27

### Added

- clj-kondo linters for the step macros, shipped in the jar. Import them with `clj-kondo --lint "$(clojure -Spath)" --dependencies --copy-configs`.

  | Linter | Level | Catches |
  | --- | --- | --- |
  | `:dbos-clj/invalid-step` | error | Step spec that is not a name string, options map or `StepOptions`; blank step name; options map without `:name`. |
  | `:dbos-clj/invalid-step-option` | warning | Unknown option keys — `->step-options` drops them, so `:max-attemps` silently disables retries — and wrong-typed option values. |
  | `:dbos-clj/empty-step-body` | warning | Step with no body. |
  | `:dbos-clj/nested-step` | error | Step inside another step. |
  | `:dbos-clj/step-body-violation` | error | `start-workflow!`, `set-event!`, `workflow-sleep` or `get-event` inside a step body. |

  Also `:ret` type annotations for `dbos.core`, so `execute-do-step!`'s nil return and the collection types of `register-workflow(s)!` / `list-app-versions` flow into the type checker.

  Hooks only add findings, so step bodies keep their normal analysis.

### Changed

- Pin clj-kondo `2026.07.24` in `.mise.toml`, matching the new `clj-kondo/clj-kondo` test dependency.

## [0.4.0] - 2026-07-26

### Changed

- Step context now goes through [trove](https://github.com/taoensso/trove)'s own context API instead of a `dbos-clj`-specific hook. Every step body runs inside `trove/with-ctx+ {:workflow/step "<name>"}`, so any `trove/log!` in a step carries the step name with no setup at all.
- **Requires trove 1.2.0 or later**, which is where that context API landed.
- **Breaking:** the `:step/start` log no longer carries `:data {:workflow/step "<name>"}`. The step name now rides in trove's `:ctx`, alongside every other log emitted in the step body, so read it from `(:ctx payload)` instead. Anything matching on `:data` goes quietly nil.

### Removed

- **Breaking:** `set-step-ctx-wrapper!` and the `*step-ctx-wrapper*` dynamic var. To tag *native* backend calls — a bare Telemere `t/log!`, a `μ/log`, an MDC-aware SLF4J layout — opt into trove's context bridge when building your log-fn instead:

  ```clojure
  (trove/set-log-fn! (trove-telemere/get-log-fn {:bridge-ctx? true}))
  ```

  One line where there were two, and the step name reaches your backend's own context without `dbos-clj` knowing which backend you picked. Bridging is supported by the Telemere, Timbre, μ/log and SLF4J (MDC-capable provider) backends.

## [0.3.0] - 2026-07-25

### Added

- `dbos.query/workflow-tree` returns a workflow with its steps and every child workflow expanded in place, recursively — the whole durable execution as one value, for debugging a fan-out at the REPL. Inputs and outputs come back as real Clojure data. Takes `{:max-depth n}` (default 10).

## [0.2.1] - 2026-07-25

### Fixed

- The functions returning a workflow handle — `start-workflow!`, `resume-workflow!`, `add-derefable`, and the client's `enqueue-workflow!` and `retrieve-workflow` — now carry a `^WorkflowHandle` return hint, so calling `.workflowId` (or any other handle method) on their result no longer emits a reflection warning.

## [0.2.0] - 2026-07-25

### Added

- Per-step logging through [trove](https://github.com/taoensso/trove): `run-step` and `do-step!` emit a `:step/start` log carrying `{:workflow/step "<name>"}`. Point trove at your own backend with `trove/set-log-fn!`.
- `set-step-ctx-wrapper!` (and the `*step-ctx-wrapper*` dynamic var) to bridge step context into a logging backend's *native* scope, so a bare `t/log!` or `μ/log` call inside a step body inherits `:workflow/step`. Defaults to a no-op.
- `AppVersioned` is now `:extend-via-metadata`, so a plain map carrying the method in its metadata can stand in for a DBOS instance or client. Useful for stubbing without a live database, and unlike `reify` it survives re-evaluating `dbos.core` in a REPL.

### Fixed

- Documentation: the trove backend example referenced a `taoensso.trove.x` namespace that does not exist; it now names a real backend. Two code samples with unbalanced parentheses were repaired, one of which nested three steps inside each other instead of running them in sequence.

## [0.1.0] - 2026-07-23

### Added

- Initial release: a Clojure wrapper over [dbos-transact-java](https://github.com/dbos-inc/dbos-transact-java) for durable workflows backed by PostgreSQL.
- `dbos.core` — instance lifecycle (`create`, `launch!`, `shutdown!`), workflow registration, `start-workflow!`, the `run-step` and `do-step!` macros with retry options, child workflows, scheduled workflows via `apply-schedules!`, durable events (`set-event!`, `get-event`), `workflow-sleep`, and `cancel-workflow!` / `resume-workflow!`.
- `dbos.client` — `create-client`, `enqueue-workflow!` and `retrieve-workflow`, for dispatching work to out-of-process executors.
- `dbos.query` — `get-workflow-status`, `list-workflows` and `list-workflow-steps`, working against either a DBOS instance or a client.
- `dbos.serializer` — a Transit serializer (recorded per row as `transit_json_verbose`) replacing DBOS's Jackson default, which cannot deserialize Clojure's persistent data structures. Supports custom read/write handlers, and boxes otherwise unhandled types rather than failing silently.
- `dbos.constants` — status strings and status sets as `.cljc`, shareable with a ClojureScript UI.
- Application-version targeting, including resolving `:latest` at dispatch time.

[unreleased]: https://github.com/shipclojure/dbos-clj/compare/v0.8.0...HEAD
[0.8.0]: https://github.com/shipclojure/dbos-clj/compare/v0.7.0...v0.8.0
[0.7.0]: https://github.com/shipclojure/dbos-clj/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/shipclojure/dbos-clj/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/shipclojure/dbos-clj/compare/v0.4.0...v0.5.0
[0.4.0]: https://github.com/shipclojure/dbos-clj/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/shipclojure/dbos-clj/compare/v0.2.1...v0.3.0
[0.2.1]: https://github.com/shipclojure/dbos-clj/compare/v0.2.0...v0.2.1
[0.2.0]: https://github.com/shipclojure/dbos-clj/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/shipclojure/dbos-clj/releases/tag/v0.1.0
