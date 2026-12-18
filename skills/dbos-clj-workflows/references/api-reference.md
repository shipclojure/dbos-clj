# dbos-clj API Reference

Contents:
- [Config keys (`dbos/create` `:config`)](#config-keys)
- [Queues](#queues)
- [start-workflow! options](#start-workflow-options)
- [enqueue-workflow! (instance)](#enqueue-workflow-instance)
- [DBOS Client (`dbos.client`)](#dbos-client)
- [Querying (`dbos.query`)](#querying)
- [Constants (`dbos.constants`)](#constants)
- [Cancel / resume](#cancel--resume)
- [App versions](#app-versions)

## Config keys

`(dbos/create {:config {...} :queues [...] :workflows [...]})` — `:app-name` plus a database source are required, everything else optional:

| Key | Meaning |
|-----|---------|
| `:datasource` | any `javax.sql.DataSource` (HikariCP pool etc.) |
| `:database-url` `:db-user` `:db-password` | JDBC url alternative to `:datasource` |
| `:migrate?` | let DBOS create/upgrade its system schema (needs DDL rights) |
| `:app-name` | required application name |
| `:app-version` | set manually in Clojure (bytecode SHA default is useless — dynamic classes) |
| `:executor-id` | id of this executor (defaults to generated) |
| `:schema` | schema for DBOS system tables (default `dbos`) |
| `:serializer` | a `DBOSSerializer`; defaults to transit (see operations.md) |
| `:listen-queues` | seq of queue names **this** executor consumes from |
| `:admin-server?` / `:admin-server-port` | DBOS admin HTTP server |
| `:scheduler-polling-interval` | `java.time.Duration` for the cron scheduler poll |
| `:use-listen-notify?` | Postgres LISTEN/NOTIFY queue wakeups (default on) |
| `:enable-patching?` | DBOS workflow patching support |
| `:database-polling-concurrency` | int; concurrent database polls DBOS may run (DBOS default when unset) |
| `:notification-coalesce-interval` | `Duration` over which LISTEN/NOTIFY wakeups coalesce (DBOS default 10ms, throws below 1ms) |
| `:conductor` | `{:domain .. :api-key .. :executor-metadata {..}}` for DBOS Conductor |

## Queues

A queue routes work to a pool of workers. Register before launch under `:queues`:

```clojure
(import '(dev.dbos.transact.workflow Queue))

(dbos/create
 {:config    {:datasource db
              :app-name "my-app"
              :listen-queues ["my-queue"]}            ; consume off "my-queue"
  :queues    [(-> (Queue. "my-queue")
                  (.withWorkerConcurrency (int 8)))]  ; 8 concurrent per executor
  :workflows [...]})
```

`Queue` builder methods (it's an immutable record): `.withConcurrency` (global cap across executors), `.withWorkerConcurrency` (per-executor cap), `.withRateLimit` (`(int limit, Duration period)`), `.withPriorityEnabled`, `.withPartitioningEnabled`, `.withPollingInterval`.

**`:queues` vs `:listen-queues`**: `:queues` *registers* a queue and its config; `:listen-queues` controls which registered queues this executor *pulls from*. The split enables one codebase, multiple roles: an API executor registers + enqueues but doesn't listen; a worker executor listens and runs the work.

DBOS 1.1 deprecates in-memory `Queue` registration (and the `Queue` builders). `:queues` still works in 0.8.x; dbos-clj moves to data-driven queue maps in 0.9.0. A queue with only half a rate limit throws at registration.

## start-workflow! options

`(dbos/start-workflow! instance wf-key id-or-opts input)` — `id-or-opts` takes three forms:

```clojure
;; 1. bare string = workflow instance id
"sync-user-john"

;; 2. options map (every key optional, but you almost always want an id)
{:workflow/id "sync-user-john"
 :workflow/queue "my-queue"                  ; name string, Queue or QueueName
 :workflow/timeout (Duration/ofMinutes 5)    ; or :none, :inherit, a Timeout
 :workflow/deduplication-id "sync-john-once" ; separate from :workflow/id
 :workflow/priority 10                       ; lower runs first; negative rejected
 :workflow/delay (Duration/ofSeconds 30)
 :workflow/app-version "1.0.0"               ; or :latest (resolved at dispatch)
 :workflow/deadline some-instant
 :workflow/queue-partition-key "tenant-42"
 :workflow/application-name "other-app"}     ; enqueue only; start-workflow! ignores it

;; 3. pre-built StartWorkflowOptions, for knobs the map doesn't model
;;    (auth, attributes...). Passed through VERBATIM: :latest resolution and
;;    blank-string guards do NOT apply.
(-> (StartWorkflowOptions.)
    (.withWorkflowId "sync-user-john")
    (.withAuthenticatedUser "john"))
```

`:workflow/timeout` values: a `Duration` (explicit), `:none` (explicitly no timeout), `:inherit` (inherit the parent workflow's timeout), or a `dev.dbos.transact.workflow.Timeout`. Anything else throws ex-info.

Returns a deref-able `WorkflowHandle`: `@handle` blocks for the (deserialized) result; `(.workflowId handle)`, `(.getStatus handle)` also available. Blank string option values are treated as absent (the Java option ctors throw on empty strings).

Throws `Workflow not registered` ex-info if `wf-key` was never registered on this instance. A pre-built `EnqueueOptions` / `DBOSClient$EnqueueOptions` throws ex-info `:error/type :dbos.core/invalid-options`.

## enqueue-workflow! (instance or client)

`(dbos/enqueue-workflow! instance-or-client wf-target id-or-opts input)` — enqueue **by name** on a queue. Takes a DBOS instance or a `DBOSClient` (`dbos.client/enqueue-workflow!` is a thin delegate to it). Needs no reference to the workflow fn; the workflow need not be registered on this instance (another process, another app sharing the system DB, another DBOS SDK).

```clojure
(dbos/enqueue-workflow! instance :myapp/sync-user
                        {:workflow/id "sync-user-john"
                         :workflow/queue "my-queue"}   ; queue REQUIRED
                        {:user-id "john-123"})
```

- `wf-target`: the namespaced workflow keyword, or a non-blank **String** name with no className — only for non-Java SDK targets (a Java executor on DBOS 1.1 can't run class-less workflows). Anything else → ex-info `:dbos.core/invalid-workflow-target`.
- `id-or-opts`: id string, options map (same keys as above), or a pre-built `dev.dbos.transact.EnqueueOptions` (verbatim). No queue → ex-info `:dbos.core/missing-queue` (`:dbos.client/missing-queue` for a `DBOSClient`). `StartWorkflowOptions` → ex-info `:dbos.core/invalid-options`, and so is a legacy `DBOSClient$EnqueueOptions` on a DBOS instance (a `DBOSClient` still accepts it, deprecated in DBOS, logging one warning per JVM).
- **Inside a workflow body** (DBOS instance) it behaves like `start-workflow!`: recorded as a parent step, child id (absent `:workflow/id`) derived from the parent's (DBOS currently uses `<parent-id>-<step>`), so replay returns the recorded child. Same rules: body only, never in a step; deterministic order (`mapv`).

`(dbos/->enqueue-options m)` builds the `EnqueueOptions` from builder keys (`:workflow-name`, `:class-name`, `:queue` (required, throws without), `:workflow-id`, `:timeout`, ..., `:application-name`); rarely needed directly.

## DBOS Client

`dbos.client` — dispatch/read from a process that doesn't run an executor (e.g. web app enqueues, worker executes). The client writes rows to DBOS's tables; it never talks to the executor directly.

```clojure
(require '[dbos.client :as client])

(def a-client
  (client/create-client
   {:datasource db              ; OR :database-url + :db-user + :db-password
    :schema "dbos"              ; match the executor's schema
    :serializer my-serializer   ; MUST match the executor's serializer
    :application-name "my-app"  ; optional: scope to one app's rows (else sees all)
    :use-listen-notify? false})) ; optional: LISTEN/NOTIFY wakeups (default false)

(client/enqueue-workflow! a-client :myapp/sync-user
                          {:workflow/id "sync-user-john"
                           :workflow/queue "my-queue"}   ; queue REQUIRED
                          {:user-id "john-123"})

(def handle (client/retrieve-workflow a-client "sync-user-john"))
@handle       ; block for result from another process

(.close a-client)  ; caller owns lifecycle
```

Things to know:

- **A queue is required** when enqueuing (map/string forms throw `:dbos.client/missing-queue` without `:workflow/queue`); a pre-built `EnqueueOptions` encodes its own queue. A legacy `DBOSClient$EnqueueOptions` is still accepted but deprecated in DBOS (one warning per JVM); a `StartWorkflowOptions` throws `:dbos.core/invalid-options`.
- **No client-side registry**: `(workflowName, className)` derive from the keyword, so a typo'd `wf-key` doesn't fail at enqueue — it surfaces as a durable `NOT_FOUND` on the worker. A String target enqueues by name only (non-Java SDK targets), as with `dbos/enqueue-workflow!`.
- `create-client` connects eagerly and checks the system DB schema version — throws if unreachable/unmigrated.
- Same database, same schema, same serializer as the executor — or inputs won't deserialize.
- The query fns, `get-event`, `cancel-workflow!` and `resume-workflow!` all accept a client too.

## Querying

`dbos.query` works identically on a DBOS instance or a `DBOSClient`. Maps in, maps out; inputs/outputs come back deserialized as real Clojure data.

```clojure
(require '[dbos.query :as query] '[dbos.constants :as const])

;; single status map by id, or nil
(query/get-workflow-status x "sync-user-john")
;; => {:workflow-id ".." :status "SUCCESS" :workflow-name ".." :class-name ".."
;;     :executor-id ".." :created-at .. :updated-at .. :app-version ".."
;;     :recovery-attempts .. :queue-name .. :input [..] :output .. :error ..
;;     :parent-workflow-id .. :priority .. :timeout-ms ..
;;     :application-name ".." :schedule-name nil}   ; schedule-name set only for cron runs

;; filtered list -> vector of status maps
(query/list-workflows x
  {:workflow-name "sync-user"          ; also :workflow-ids, :queue-name,
   :statuses [const/status-pending     ; :executor-ids,
              const/status-enqueued]   ; :start-time/:end-time (OffsetDateTime),
   :workflow-id-prefix "sync-"         ; :offset, :load-input?, :load-output?
   :application-names ["my-app"]       ; list-style filters take one string
   :schedule-names ["nightly-cleanup"] ; or a collection (= workflow keyword's name)
   :limit 50
   :sort-desc? true})
;; :status (single string) is a deprecated alias of :statuses.

;; recorded steps in execution order
(query/list-workflow-steps x "sync-user-john")
;; => [{:function-id 0 :function-name "fetch-from-db" :output {..} :error nil
;;      :child-workflow-id nil :started-at .. :completed-at ..
;;      :serialization "transit_json_verbose"   ; nil for a step that only starts a child
;;      :application-name "my-app"} ..]

;; whole execution tree - parent status + :steps, children expanded in place
(query/workflow-tree x "sync-all-users" {:max-depth 10})
```

`workflow-tree` notes: awaiting a child records a second `DBOS.getResult` step pointing at the same child (expanded once, at the starting step); `workflow-sleep` shows as a `DBOS.sleep` step whose output is the wake-up time. One query per workflow in the tree — debugging tool, not hot-path.

## Constants

`dbos.constants` is pure-data `.cljc` (shareable with a CLJS UI): `status-pending`, `status-enqueued`, `status-delayed` (enqueued with `:workflow/delay`, not yet eligible), `status-success`, `status-error`, `status-cancelled`, `status-max-recovery-attempts-exceeded`, plus sets `in-progress-statuses` (pending, enqueued, delayed), `error-statuses`, `terminal-statuses`, `all-statuses`.

## Cancel / resume

Work on either a DBOS instance or a `DBOSClient`:

```clojure
(dbos/cancel-workflow! x "wf-id")     ; marks CANCELLED, stops further steps; returns id
@(dbos/resume-workflow! x "wf-id")    ; resumes from where it left off; derefable handle
```

## App versions

```clojure
(dbos/get-latest-app-version x)        ; {:version-id .. :version-name .. :application-name ..} or nil
(dbos/list-app-versions x)             ; vector of version maps
(dbos/set-latest-app-version! x "id")  ; pin latest, overriding DBOS's pinning
```

All accept an instance or client. `{:workflow/app-version :latest}` in dispatch options resolves via `get-latest-app-version` at dispatch time.

## Events

```clojure
;; INSIDE the workflow body only (throws in a step or outside a workflow).
;; Durable, idempotent under replay, last write wins - no step wrapper needed.
(dbos/set-event! dbos :progress {:done 3 :total 10})

;; OUTSIDE - non-blocking read of latest value (nil if none). Instance or client.
(dbos/get-event x "wf-id" :progress)
```
