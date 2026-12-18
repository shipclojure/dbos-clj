# dbos-clj

[![Clojars Project](https://img.shields.io/clojars/v/com.shipclojure/dbos-clj.svg)](https://clojars.org/com.shipclojure/dbos-clj)
[![CI](https://github.com/shipclojure/dbos-clj/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/shipclojure/dbos-clj/actions/workflows/ci.yml)

A small wrapper over [dbos-transact-java](https://github.com/dbos-inc/dbos-transact-java) to support durable workflows backed by PostgreSQL or CockroachDB in Clojure.

## Table of contents

- [Why use it?](#why-use-it)
- [Installation](#installation)
  - [Compatibility](#compatibility)
- [Getting started](#getting-started)
- [Configuration & lifecycle](#configuration--lifecycle)
  - [Config keys](#config-keys)
  - [Queues](#queues)
- [Workflow dispatch](#workflow-dispatch)
  - [Timeouts](#timeouts)
  - [App version](#app-version)
  - [Child workflows](#child-workflows)
  - [Enqueuing by name](#enqueuing-by-name)
  - [Scheduled workflows](#scheduled-workflows)
- [Writing workflows](#writing-workflows)
  - [What should you wrap in a dbos step](#what-should-you-wrap-in-a-dbos-step)
  - [The step macros in more details](#the-step-macros-in-more-details)
  - [Linting steps with clj-kondo](#linting-steps-with-clj-kondo)
  - [REPL-driven development](#repl-driven-development)
- [Storage](#storage)
- [Serialization](#serialization)
  - [Injecting your own transit handlers](#injecting-your-own-transit-handlers)
  - [Unhandled types (the `java-object` box)](#unhandled-types-the-java-object-box)
  - [Bringing your own serializer](#bringing-your-own-serializer)
- [DBOS Client](#dbos-client)
- [Querying workflows](#querying-workflows)
  - [Inspecting a whole workflow tree](#inspecting-a-whole-workflow-tree)
- [Cancelling & resuming workflows](#cancelling--resuming-workflows)
- [Events](#events)
- [Logging](#logging)
  - [Step context inside step bodies](#step-context-inside-step-bodies)
- [Upgrading from 0.7 (DBOS 1.0 → 1.1)](#upgrading-from-07-dbos-10--11)
- [AI agent skill](#ai-agent-skill)
- [Development](#development)
  - [Tests](#tests)
  - [Logs](#logs)
  - [Releasing](#releasing)
  - [Other tasks](#other-tasks)
  - [Configuration](#configuration)
- [Acknowledgments](#acknowledgments)

## Why use it?

If you need durable execution & *resumable workflows* (read a great write-up on it here: [Demystifying Determinism in Durable Execution](https://jack-vanlightly.com/blog/2025/11/24/demystifying-determinism-in-durable-execution)) - DBOS is a much more lightweight alternative to something like [Temporal](https://temporal.io/) where you need to deploy a separate service just to start using it.
With DBOS, all you need is a PostgreSQL DB and you can start writing durable workflows.

The Java version of DBOS has some weird kinks when it comes to interop with clojure that you can only discover through usage. That experience is boiled down to this library. It brings both functionality & ergonomics.

## Installation

Deps:
```clojure
com.shipclojure/dbos-clj {:mvn/version "0.8.0"}
```

Or lein:

```clojure
[com.shipclojure/dbos-clj "0.8.0"]
```

### Compatibility

Each `dbos-clj` minor line is built against one `dbos-transact-java` release, which it pulls in for you:

| dbos-clj        | dbos-transact-java |
|-----------------|--------------------|
| 0.7.x           | 1.0.0              |
| 0.8.x           | 1.1.1              |
| 0.9.x (planned) | 1.2.0              |

DBOS requires the **whole fleet** to be on 1.1 before anything moves to 1.2, so upgrade through 0.8.x - don't jump from 0.7 to 0.9. And don't pin `dev.dbos/transact` down to 1.1.0 yourself: 1.1.1 is what keeps payloads intact when Conductor exports/imports workflows between 1.1 and 1.2.

Coming from 0.7? Read [Upgrading from 0.7 (DBOS 1.0 → 1.1)](#upgrading-from-07-dbos-10--11) first.


## Getting started

You should read and familiarise yourself with the official [DBOS docs](https://docs.dbos.dev/).

```clojure
(require '[dbos.core :as dbos])

;; Your java.sql.Datasource DB
(def db (initialise-psql-conn!))

(defn sync-db-with-remote
  [dbos {:keys [user-id]}]
  ;; Use run-step when you need the result of your step
  (let [result (dbos/run-step dbos "fetch from db"
                 (sql-fetch db user-id))]
    ;; If you don't need the result of the operation, prefer using `do-step!` as
    ;; it only persists that the step ran, NOT the result. Useful to avoid large
    ;; data chunks being persisted for no reason.
    (dbos/do-step! dbos "sync with remote"
      (api! :post "/remote" {:body result}))

    ;; final result of the workflow
    {:success true}))

(def wf-definition {:workflow/key :workflow/sync-db-with-remote
                    :workflow/fn sync-db-with-remote})


(def dbos-instance
  (dbos/create
   {:config {:datasource db ;; Your java.sql.Datasource DB (HikariCP etc.)
             :app-name "My DBOS clojure app"
             :app-version "1.0.0" ;; See App Version section in the README
             :executor-id "my-clj-dbos-executor" ;; ID of the executor that runs the workflows
             ;; DB schema where DBOS creates its internal tables - optional, defaults to `dbos`
             :schema "dbos"}
    :workflows [wf-definition]}))

;; Launch the dbos instance - creates tables, starts checking for work to be
;; done
(dbos/launch! dbos-instance)

;; Start a workflow - This will run on an executor thread
(def handle (dbos/start-workflow!
             dbos-instance ;; instance
             :workflow/sync-db-with-remote ;; workflow name
             "sync-user-john-to-remote" ;;workflow instance id
             {:user-id "john-123"} ;; workflow input
             ))

;; do some other work

;; wait for result on the original thread
@handle ;; => {:success true}

;; Later close the executor
(dbos/shutdown! dbos-instance)
```

## Configuration & lifecycle

The library holds no global state - *you* own the instance. `create` builds the `DBOSConfig`, registers your queues and workflows, and hands back the raw `DBOS` instance, but it does **not** launch. You launch when you're ready and shut down on the way out, so it drops cleanly into whatever component system you use (Integrant, mount, a bare atom):

```clojure
(def dbos-instance (dbos/create {:config {...} :queues [...] :workflows [...]}))
(dbos/launch! dbos-instance)     ; creates/migrates tables, starts polling for work
;; ... app runs ...
(dbos/shutdown! dbos-instance)   ; drains in-flight workflows, stops the executor
```

Queues and workflows can only be registered **before** launch - that's exactly why `create` (register) and `launch!` (go live) are separate steps.

### Config keys

`:datasource` and `:app-name` are the only things you really need; everything else is optional:

- **Database** - either `:datasource` (a `javax.sql.DataSource` like a HikariCP pool), or a JDBC url DBOS opens itself via `:database-url` + `:db-user` + `:db-password`. `:migrate?` lets DBOS create/upgrade its own system tables (needs DDL rights).
- **Identity** - `:app-name`, `:app-version` (see [App version](#app-version)), `:executor-id` (defaults to a generated id), `:schema` (where DBOS puts its tables, defaults to `dbos`).
- **Serializer** - `:serializer`, a `DBOSSerializer`; defaults to the Transit one (see [Serialization](#serialization)).
- **Queues** - `:listen-queues`, a seq of queue names *this* executor should consume from (see below).
- **Admin HTTP server** - `:admin-server?` to enable it, `:admin-server-port` for the port.
- **Other knobs** - `:scheduler-polling-interval` (a `java.time.Duration`), `:use-listen-notify?` (Postgres LISTEN/NOTIFY for queue wakeups, on by default), `:enable-patching?`, `:database-polling-concurrency` (int, how many database polls DBOS may run concurrently; DBOS picks a default), `:notification-coalesce-interval` (a `Duration` over which LISTEN/NOTIFY wakeups are coalesced; DBOS defaults to 10ms and throws below 1ms).
- **Conductor** - `:conductor {:domain .. :api-key .. :executor-metadata {..}}` for DBOS Conductor.

### Queues

A queue routes work to a pool of workers. Build one with the `Queue` builders (size the worker pool, rate-limit, ...) and hand it to `create` under `:queues` - it has to exist before launch:

```clojure
(import '(dev.dbos.transact.workflow Queue))

(def dbos-instance
  (dbos/create
   {:config    {:datasource db
                :app-name "my-app"
                :listen-queues ["my-queue"]}              ; consume work off "my-queue"
    :queues    [(-> (Queue. "my-queue")
                    (.withWorkerConcurrency (int 8)))]    ; up to 8 concurrent per executor
    :workflows [wf-definition]}))
```

`:queues` and `:listen-queues` are independent: `:queues` *registers* each queue and its config (concurrency, rate limits), while `:listen-queues` controls which registered queues this executor actually *pulls work from*. That split is what lets you run separate executors off one codebase - e.g. an API executor that registers a queue and enqueues onto it but doesn't listen, and a worker executor that listens and runs the work.

> DBOS 1.1 deprecates registering in-memory `Queue` instances in favour of database-backed queues (removal is planned for DBOS 2.0). `:queues` keeps working in 0.8.x; dbos-clj will move to data-driven queue maps in 0.9.0. No action needed yet.

## Workflow dispatch

There are two ways to kick off a workflow: `start-workflow!` runs a workflow registered on *this* instance, and `enqueue-workflow!` drops it on a queue **by name** for whichever executor listens there to pick up. `dbos.core/enqueue-workflow!` takes either a DBOS instance or a `DBOSClient` (see [Enqueuing by name](#enqueuing-by-name) and [DBOS Client](#dbos-client)); `dbos.client/enqueue-workflow!` is the same function for client code that prefers the client namespace.

All of them take the workflow **id-or-opts** as their third argument, and you can pass it three different ways:

```clojure
(import '(dev.dbos.transact StartWorkflowOptions))
(import '(java.time Duration))

;; 1. a bare string - just the workflow instance id
(dbos/start-workflow! dbos-instance :workflow/sync-db-with-remote
                      "sync-user-john-to-remote"
                      {:user-id "john-123"})

;; 2. an options map - every key is optional, but you almost always want an id
(dbos/start-workflow! dbos-instance :workflow/sync-db-with-remote
                      {:workflow/id "sync-user-john-to-remote"
                       :workflow/queue "my-queue"          ; a name string, Queue or QueueName
                       :workflow/timeout (Duration/ofMinutes 5) ; or :none / :inherit - see Timeouts
                       :workflow/deduplication-id "sync-john-once"
                       :workflow/priority 10               ; lower runs first
                       :workflow/delay (Duration/ofSeconds 30)
                       :workflow/app-version "1.0.0"       ; or :latest - see App Version
                       :workflow/queue-partition-key "tenant-42"}
                      {:user-id "john-123"})

;; 3. an already-built StartWorkflowOptions, for a knob the map doesn't model
;;    (auth, attributes, ...). It's passed straight through, untouched - so
;;    :latest app-version resolution and blank-string guards do NOT apply here.
(dbos/start-workflow! dbos-instance :workflow/sync-db-with-remote
                      (-> (StartWorkflowOptions.)
                          (.withWorkflowId "sync-user-john-to-remote")
                          (.withAuthenticatedUser "john"))
                      {:user-id "john-123"})
```

The map also takes `:workflow/deadline` (an `Instant`) and, for enqueuing only, `:workflow/application-name` - the DBOS application the workflow belongs to when several apps share one system database (`start-workflow!` ignores it - the exported clj-kondo config flags it, see [Linting](#linting-steps-with-clj-kondo)). The pre-built form must match the call: `start-workflow!` takes a `StartWorkflowOptions`, `enqueue-workflow!` a `dev.dbos.transact.EnqueueOptions` (a `DBOSClient` also still accepts a legacy `DBOSClient$EnqueueOptions`, deprecated in DBOS; a DBOS instance rejects it). Mixing them up throws `ex-info` with `:error/type :dbos.core/invalid-options`.

The **workflow instance id** is your idempotency key: start the same id twice and DBOS replays the recorded run instead of executing it again. You can access the instance id with `(dbos/workflow-id)` from inside the workflow body, or outside from the resulting handle with `(.workflowId handle)`.

Omit the id entirely - pass `nil`, or a map without `:workflow/id` - and DBOS assigns a random UUID. You lose idempotent replay (there's no stable key to dedupe on), but you can still read the generated id off the handle.

Enqueuing looks the same, but **requires a queue** (that's how a worker finds the work - there is no default queue). Leave it out and you get an `ex-info` with `:error/type :dbos.core/missing-queue` (`:dbos.client/missing-queue` from the client):

```clojure
;; from a process running a DBOS instance
(dbos/enqueue-workflow! dbos-instance :workflow/sync-db-with-remote
                        {:workflow/id "sync-user-john-to-remote"
                         :workflow/queue "my-queue"}      ; required
                        {:user-id "john-123"})

;; or from a process that only holds a DBOSClient - same function, same options
(dbos/enqueue-workflow! a-client :workflow/sync-db-with-remote
                        {:workflow/id "sync-user-john-to-remote"
                         :workflow/queue "my-queue"}    ; required
                        {:user-id "john-123"})
```

### Timeouts

`:workflow/timeout` takes a `java.time.Duration`, `:none` (explicitly no timeout), `:inherit` (inherit the parent workflow's timeout), or a pre-built `dev.dbos.transact.workflow.Timeout`. Anything else throws `ex-info`:

```clojure
{:workflow/timeout (Duration/ofMinutes 5)}   ; explicit timeout
{:workflow/timeout :none}                    ; explicitly no timeout
{:workflow/timeout :inherit}                 ; whatever the parent workflow has
```

Leave `:workflow/timeout` out and, inside a workflow body, you get `:inherit` (unless DBOS has an ambient `WorkflowOptions` timeout set; outside a workflow, and from a `DBOSClient`, there is nothing to inherit, so no timeout).

An explicit timeout (a `Duration`) can't be combined with `:workflow/deadline` when enqueuing: `enqueue-workflow!` throws `ex-info` with `:error/type :dbos.core/invalid-options` (DBOS rejects the pair). `:none` and `:inherit` can be combined with a deadline. `start-workflow!` doesn't check this.

### App version

Every workflow row records the `:app-version` that started it, and by default a workflow only runs on an executor whose version matches. That's usually what you want (a workflow keeps running the code it started on), but it bites when your enqueue side and your worker are on different deploys - the work can sit unclaimed. Pin it explicitly when you need to:

```clojure
;; pin to a concrete version
{:workflow/app-version "1.0.0"}

;; or resolve the latest registered version at dispatch time
{:workflow/app-version :latest}
```

If you make changes to a workflow, you should bump the `app-version` with which your executors start, because you don't want executors on version `1.1.0` to pick up up workflows dispatched on `1.0.0`.

By default, `dbos-transact-java` will compute the `app-version` as a SHA from the bytecode of the classes defining the workflows. This is dynamic in Clojure so the app version computes a new SHA on each dbos instance creation. Therefore, we need to maintain an app version manually.

See also [DBOS Patching](https://docs.dbos.dev/java/tutorials/upgrading-workflows#patching) as a way to ship breaking changes in an environment where you have executors on different app versions.

### Child workflows

Inside a workflow body you can fan out to **child workflows** with `start-workflow!` - the same fn used to dispatch top-level workflows. Called from within a workflow body, DBOS records the parent/child link via ambient context. Call it from the body only - never from inside a step - and start the children in a deterministic order (`mapv`, never `pmap`/`future`), because DBOS keys the parent/child link on call order for replay:

```clojure
(defn parent [dbos {:keys [ids]}]
  (let [handles (mapv (fn [id]
                        (dbos/start-workflow!
                         dbos :workflow/sync-db-with-remote
                         {:workflow/id (str (dbos/workflow-id) "|" id)}
                         {:user-id id}))
                      ids)]
    ;; start them all first, then await - that's where the parallelism comes from
    {:results (mapv deref handles)}))
```

### Enqueuing by name

`dbos/enqueue-workflow!` enqueues a workflow on a queue by its name - it needs no reference to the workflow fn, and the workflow does **not** have to be registered on this instance. That makes it the tool for targeting a workflow owned by another process or by another application sharing the system database. It takes a DBOS instance or a `DBOSClient` as its first argument, so executors and client-only processes enqueue the same way.

Called from inside a workflow body (with a DBOS instance) it behaves like `start-workflow!`: the enqueue is recorded as a step of the parent and, without an explicit `:workflow/id`, the child gets an id derived from the parent's (DBOS currently uses `<parent-id>-<step>`), so replaying the parent returns the recorded child instead of enqueuing it twice. The same body-only, deterministic-order rules as [Child workflows](#child-workflows) apply:

```clojure
(defn enqueue-parent [{:keys [queue]} dbos input]
  (let [handle (dbos/enqueue-workflow! dbos :workflow/sync-db-with-remote
                                       {:workflow/queue queue}   ; required
                                       input)]
    {:child/workflow-id (.workflowId handle)
     :child/result @handle}))
```

The target is normally the workflow's namespaced keyword. A plain **String** names a workflow with no `className` - for workflows registered by another DBOS SDK (Python, TypeScript, Go), which look workflows up by name alone. Java executors on DBOS 1.1 can't run class-less workflows, so only use the String form for non-Java targets - and remember the input is written with *your* configured serializer, so the other side has to be able to read it. Anything else throws `ex-info` with `:error/type :dbos.core/invalid-workflow-target`.

```clojure
(dbos/enqueue-workflow! dbos-instance "process_payment"     ; e.g. a Python workflow
                        {:workflow/queue "payments"
                         :workflow/application-name "billing"}
                        {:order-id "o-42"})
```

### Scheduled workflows

A workflow runs on a cron schedule when its definition carries a `:workflow/schedule`. The fn is otherwise ordinary, except DBOS invokes it on each tick with `{:scheduled/at <Instant> :schedule/context <ctx>}` as the `input` - so destructure `:scheduled/at` for the fire time:

```clojure
(defn nightly-cleanup [deps dbos {:scheduled/keys [at]}]
  (dbos/run-step dbos "sweep-expired"
    (delete-expired! (:db deps) at))
  {:success true})

(def wf-definition
  {:workflow/key :workflow/nightly-cleanup
   :workflow/fn (partial nightly-cleanup {:db db})
   :workflow/schedule {:cron "0 0 3 * * *"}})   ; every day at 03:00:00
```

The cron string is the **6-field** form `second minute hour day-of-month month day-of-week` (e.g. `"*/2 * * * * *"` fires every 2 seconds), so it includes seconds - not the usual 5-field crontab.

Registering the workflow (via `create`) is *not* enough to make it fire - you also have to install the schedule row, **after** launch, with `apply-schedules!`. Pass it the same definitions; it's a no-op for any that don't carry a `:workflow/schedule`:

```clojure
(def dbos-instance
  (dbos/create {:config {...} :workflows [wf-definition]}))

(dbos/launch! dbos-instance)
(dbos/apply-schedules! dbos-instance [wf-definition])   ; after launch!
```

A schedule can optionally target a queue with `{:cron "..." :queue "my-queue"}`. Without a queue it fires on the registering executor directly; with one, run `apply-schedules!` on the executor(s) that listen on that queue so the ticks fan out to your worker pool.

## Writing workflows

A workflow is a plain Clojure fn. Its shape is `[dbos input]` (or `[deps dbos input]` when you close deps over it with `partial` at registration). `dbos` is the live instance, `input` is a single serializable map - and `input` is the *only* thing persisted for recovery, so it can't carry a db pool or an API client. Close those over the fn instead:

```clojure
{:workflow/key :workflow/sync-db-with-remote
 :workflow/fn (partial sync-db-with-remote {:db db :api api-client})}
```

Names are effectively **frozen**: the keyword's name and namespace become the `workflowName`/`className` DBOS stores in the DB and matches on recovery. Renaming a workflow orphans its in-flight instances.

A workflow definition is just a map. Its keys:

- `:workflow/key` (required) - a **namespaced keyword**; its name/namespace become the DBOS `workflowName`/`className` (the frozen identity above).
- `:workflow/fn` (required) - the `[dbos input]` fn (or `[deps dbos input]` closed over `deps`).
- `:workflow/max-recovery-attempts` (optional int) - cap on how many times DBOS retries a workflow that keeps crashing before it's parked as `MAX_RECOVERY_ATTEMPTS_EXCEEDED`. Leave it off for the DBOS default.
- `:workflow/schedule` (optional) - `{:cron "..."}` (with an optional `:queue`) to run it on a cron; see [Scheduled workflows](#scheduled-workflows).

```clojure
{:workflow/key :workflow/sync-db-with-remote
 :workflow/fn (partial sync-db-with-remote {:db db :api api-client})
 :workflow/max-recovery-attempts 5}
```

### What should you wrap in a dbos step

A step's contract is *"executed at least once, never re-run after it completes."* On replay, a finished `run-step` returns its **recorded** value without executing the body again. That single guarantee decides what belongs in a step:

- **Wrap anything non-deterministic** the workflow later depends on - random ids, timestamps, external API calls, DB reads. Recovery replays the recorded value, so every run takes the same branches. Code *between* steps must be deterministic; it re-runs from scratch on recovery.

- **`run-step` persists the return value; `do-step!` doesn't.** Use `run-step` when you need the result later (keep it small - it's serialized). Use `do-step!` for side-effects whose result you don't need (a DB write, firing a notification). `do-step!` just persists the fact that the step ran, so it can be skipped on later resume.
- **Logging - debatable**. If you wrap logging inside a step, when a workflow is resumed/retried, the log doesn't issue again. This might be relevant to you if you want to see logs from the retry of the workflow. Up to you. We currently **don't** wrap logging operations in steps.
- **Split independently-retriable work into separate steps.** A step retries as a whole, never partially. Keep "call a rate-limited API" and "write the result to the DB" as two steps - fused, a failed DB write forces the expensive fetch to redo too.
- `workflow-sleep` is durable - the wake-up time is persisted, not the thread, so it survives restarts.
- **Never start a child workflow from inside a step** - do it from the body.

```clojure
(defn sync-db-with-remote [{:keys [db api]} dbos {:keys [user-id]}]
  (let [row (dbos/run-step dbos "fetch from db"     ; DB read -> step
              (sql-fetch db user-id))]
    (t/log! :sync/fetched {:user-id user-id})       ; bare log, not wrapped in a step
    (dbos/do-step! dbos "sync with remote"          ; side-effect -> do-step!
      (api! :post "/remote" {:body row}))
    {:success true}))                                ; deterministic result
```

#### Step retries

Both step macros take a name string **or** an options map to configure DBOS retries. A bare name means no retry (`:max-attempts` 1); a map opts in:

```clojure
(dbos/run-step dbos {:name "fetch-user"
                     :max-attempts 3
                     :retry-interval (java.time.Duration/ofSeconds 2)
                     :backoff-rate 2.0}
  (api/get-user id))
```

Map keys: `:name` (required), `:max-attempts`, `:retry-interval` (a `Duration`), `:backoff-rate` (double), `:retry?` (predicate fn of `Throwable` -> boolean). A pre-built `StepOptions` is also accepted.

### The step macros in more details

`dbos-clj` exposes some quality of life macros.  The [Official DBOS clojure getting started example](https://github.com/dbos-inc/dbos-demo-apps/blob/main/clojure/dbos-starter/src/dbos_starter/core.clj) shows usage like:

```clojure
(defn- step-one []
  (Thread/sleep 5000)
  (log/infof "Workflow %s step 1 completed!" (DBOS/workflowId)))

(defn- step-two []
  (Thread/sleep 5000)
  (log/infof "Workflow %s step 2 completed!" (DBOS/workflowId)))

(defn- step-three []
  (Thread/sleep 5000)
  (log/infof "Workflow %s step 3 completed!" (DBOS/workflowId)))

(defn example-workflow [^DBOS dbos]
  (.runStep dbos step-one "stepOne")
  (.setEvent dbos steps-event (Integer/valueOf 1))
  (.runStep dbos step-two "stepTwo")
  (.setEvent dbos steps-event (Integer/valueOf 2))
  (.runStep dbos step-three "stepThree")
  (.setEvent dbos steps-event (Integer/valueOf 3)))
```

with `dbos-clj` running steps can use the macros that inline the function definitions:

```clojure
;; Much more concise
(defn example-workflow [^DBOS dbos]
  (do-step! dbos "stepOne"
    (Thread/sleep 5000)
    (log/infof "Workflow %s step 1 completed!" (DBOS/workflowId)))

  (do-step! dbos "stepTwo"
    (Thread/sleep 5000)
    (log/infof "Workflow %s step 2 completed!" (DBOS/workflowId)))

  (do-step! dbos "stepThree"
    (Thread/sleep 5000)
    (log/infof "Workflow %s step 3 completed!" (DBOS/workflowId))))
```

```clojure
(defn execute-step
  "Run a value-returning step via DBOS (result persisted). Redef seam for tests."
  [^DBOS dbos step thunk]
  (.runStep dbos
            ^ThrowingSupplier (reify ThrowingSupplier (execute [_] (thunk)))
            ^StepOptions (->step-options step)))

(defn execute-do-step!
  "Run a side-effect-only step via DBOS (result NOT persisted). Redef seam for tests."
  [^DBOS dbos step thunk]
  (.runStep dbos
            ^ThrowingRunnable (reify ThrowingRunnable (execute [_] (thunk) nil))
            ^StepOptions (->step-options step)))

(defmacro run-step
  "Run a workflow step that RETURNS a value (persisted for durable replay).
  `step` is a name string, or an options map for retries (see `->step-options`),
  or a pre-built StepOptions."
  [dbos step & body]
  `(let [step# ~step]
     (execute-step ~dbos step# (fn [] ~@body))))

(defmacro do-step!
  "Run a workflow step for SIDE-EFFECTS only; result NOT persisted.
  `step` is a name string, or an options map for retries (see `->step-options`),
  or a pre-built StepOptions."
  [dbos step & body]
  `(let [step# ~step]
     (execute-do-step! ~dbos step# (fn [] ~@body))))

```

### Linting steps with clj-kondo

Most of the step rules above are the kind a linter can enforce, so `dbos-clj` ships a clj-kondo config in its jar. Import it once:

```bash
mkdir -p .clj-kondo
clj-kondo --lint "$(clojure -Spath)" --dependencies --copy-configs
```

That drops the config into `.clj-kondo/imports/com.shipclojure/dbos-clj/`, which clj-kondo picks up automatically from then on. Add `.clj-kondo/imports/` to your `.gitignore` and re-run the command when you bump the dependency.

What it catches:

| Linter                          | Level   | Catches                                                                                                                                              |
|---------------------------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------------|
| `:dbos-clj/invalid-step`        | error   | A step spec that can never be valid - a keyword, `nil`, a number, a vector - plus a blank step name and an options map missing its required `:name`. |
| `:dbos-clj/invalid-step-option` | warning | Unknown keys in the options map, and option values of the wrong type.                                                                                |
| `:dbos-clj/empty-step-body`     | warning | A step with no body: recorded as having run, but does nothing.                                                                                       |
| `:dbos-clj/nested-step`         | error   | A step inside another step's body.                                                                                                                   |
| `:dbos-clj/step-body-violation` | error   | `start-workflow!`, `enqueue-workflow!`, `set-event!`, `workflow-sleep` or `get-event` called from inside a step body.                                |
| `:dbos-clj/ignored-application-name` | warning | `:workflow/application-name` in an options map literal passed to `start-workflow!`, which silently ignores it. Only `enqueue-workflow!` honours it. |

The one worth the install on its own is the unknown-option check. `->step-options` destructures the map, so a typo is not an error - it is silently dropped, and your step quietly stops retrying:

```clojure
(dbos/run-step dbos {:name "fetch-user" :max-attemps 3}   ; :max-attempts
  (api/get-user id))
;;                                      ^ warning: Unknown step option
;;                                        :max-attemps - it is silently ignored.
```

And the replay rules from the section above become mechanical:

```clojure
(dbos/run-step dbos "ship"
  (dbos/start-workflow! dbos :order/ship {} row))
;; ^ error: `start-workflow!` must be called from the workflow body, not from
;;   inside `run-step` - a step body is skipped on replay, so the child would
;;   never be started again and parent linkage is lost.
```

The config also carries `:ret` type annotations for `dbos.core` - notably that `execute-do-step!` (what `do-step!` expands to) returns nil, so using a `do-step!` result gets flagged. They are `:ret`-only on purpose: an `:args` annotation trips an `Insufficient input.` false positive in clj-kondo builds older than `2026.07.24`, including the one clojure-lsp bundles.

Every linter is namespaced under `:dbos-clj/`, so you can turn any of them down in your own `.clj-kondo/config.edn`:

```clojure
{:linters {:dbos-clj/empty-step-body {:level :off}}}
```

The hooks only add findings - they never rewrite your code, so step bodies keep their normal analysis (arities, unresolved symbols, unused bindings, and type inference on locals).

### REPL-driven development

Iterating on a workflow body shouldn't require Postgres, `create`, or `launch!`. Pass the keyword sentinel `:dbos.core/dev` instead of a live DBOS instance and the body just runs:

```clojure
(require '[dbos.core :as dbos])

(defn process-order
  [dbos {:keys [order-id]}]
  (let [order (dbos/run-step dbos "fetch-order"
                (db/fetch-order order-id))]
    (dbos/do-step! dbos {:name "notify" :max-attempts 3}
      (email/send-confirmation! order))
    (dbos/set-event! dbos :order/status "done")
    order))

;; In the REPL - no DBOS instance, no database:
(process-order ::dbos/passthrough {:order-id "o-123"})
```

Semantics under the passthrough sentinel:

- Step bodies run **inline** on the calling thread - nothing is persisted, nothing is durable, no replay.
- **No retries** - a failing step throws immediately, even with `:max-attempts` set.
- Step options are still **validated eagerly** (a map missing `:name`, a blank name, etc. throw `ex-info` exactly like normal DBOS execution would).
- `do-step!` still returns `nil`, matching normal DBOS execution.
- `workflow-sleep` becomes a plain (non-durable) `Thread/sleep` of the same duration, with a log line so long sleeps are visible.
- `set-event!` only logs the event; nothing is stored, and `get-event` can't read it back.
- No support for starting child workflows under `:dbos.core/passthrough` execution

Step logging context (see [Logging](#logging)) is preserved, so dev-mode runs produce the same `:workflow/step`-tagged log lines as production.

## Storage

DBOS keeps everything in its own schema (defaults to `dbos`, override with `:schema`). Two tables do the heavy lifting:

- `dbos.workflow_status` - one row per workflow instance: its id, status, name, class, executor, app version, queue, and the serialized input/output.
- `dbos.operation_outputs` - one row per step (`run-step`/`do-step!`), keyed by `(workflow_uuid, function_id)`, with the step's serialized output.

On recovery DBOS reads these back: a workflow resumes from the last step that completed, replaying the recorded outputs instead of re-executing them.

```sql
select workflow_uuid, status, name, class_name, output, serialization
from dbos.workflow_status order by created_at desc;

select workflow_uuid, function_name, output
from dbos.operation_outputs order by function_id;
```

Because `dbos-clj` swaps in a Transit `json-verbose` serializer, the payloads are **human-readable** and round-trip as real Clojure data. A workflow started with input `{:user-id "john-123"}` that returns `{:success true}` stores:

| column          | value                      |
|-----------------|----------------------------|
| `inputs`        | `{"~:user-id":"john-123"}` |
| `output`        | `{"~:success":true}`       |
| `serialization` | `transit_json_verbose`     |

The `~:` prefix is Transit's tag for a keyword; scalars stay plain (`[1,2,3]` is just `[1,2,3]`). The `serialization` column records the format name per row - treat `transit_json_verbose` as frozen once you have live workflow data, since it's how DBOS knows which reader to use.


## Serialization

Workflow inputs, outputs, errors and results/errors from each step are serialized in the database. In case of a crash, the workflow is retried from the last successful persisted step.

### Why does `dbos-clj` bring its own serialization. What's wrong with the default in DBOS?
The dbos-transact-java, uses [jackson-databind](https://github.com/FasterXML/jackson-databind) to serialize/deserialize objects. The default cannot be used in clojure because when deserializing persistent data structures, jackson tries to mutate them in place causing them to throw. Because of this, [Transit](https://github.com/cognitect/transit-clj) is used as the serializer, defaulting to DBOS's default serializer when transit doesn't have handlers for that particular object.

You can also provide your own serializer, but ensure it behaves well with persistent data structure deserialization.

### Injecting your own transit handlers

Out of the box the serializer bundles **no** custom handlers, so plain Clojure data (keywords, UUIDs, collections) round-trips fine, but types like `java.time` values don't get first-class fidelity. Pass your app-wide handlers to `transit-serializer` and wire the result in through `:serializer`:

```clojure
(require '[dbos.serializer :as serializer])

(def ser
  (serializer/transit-serializer
   {:write-handlers my.app.transit/write-handlers
    :read-handlers  my.app.transit/read-handlers}))

(dbos/create {:config {:app-name "my-app" :datasource db :serializer ser} ...})
```

### Unhandled types (the `java-object` box)

When a value has no transit handler, the serializer doesn't give up - it boxes it as a `java-object`: `{:java-object/class .. :java-object/repr .. :java-object/jackson ..}`, and reconstructs the real object on read. Two cases fail loudly instead, both by design (a durable system shouldn't silently persist or resurrect bad state):

- **On write** - if the value can't round-trip through DBOS's own Jackson serializer either (e.g. an atom), serialization **throws** `:dbos.serializer/unserializable` and fails the step/workflow. Fix it to return serializable data.
- **On read** - if a boxed value's class is missing or has changed shape on the JVM doing the read, it **throws** `:dbos.serializer/reconstruct-failed`.

The format name recorded per row is the frozen `transit_json_verbose` - it's how DBOS knows which reader to use, so don't change it once you have live data. For types that must survive with full fidelity, a real transit handler beats leaning on the java-object box.

### Bringing your own serializer

Transit is just the default. `:serializer` - accepted by both `dbos-config` (the `:config` map you pass to `create`) and `create-client` - takes **any** `dev.dbos.transact.json.DBOSSerializer`, so you can swap the format entirely. The interface is five methods: `name`, `serialize`/`deserialize`, and `serializeThrowable`/`deserializeThrowable`. Three things to know:

- `serialize` must return a **String**, so a binary codec like [Nippy](https://github.com/taoensso/nippy) has to base64-encode its bytes.
- `name` is recorded per row and is **frozen** - never change it once you have live data (it's how DBOS picks the reader).
- The DBOS instance and every `DBOSClient` that touch the same rows must use the **same** serializer.

```clojure
(require '[taoensso.nippy :as nippy])
(import '(dev.dbos.transact.json DBOSSerializer)
        '(java.util Base64))

(defn nippy-serializer []
  (let [enc (Base64/getEncoder)
        dec (Base64/getDecoder)]
    (reify DBOSSerializer
      (name [_] "nippy_base64")                    ; frozen once data exists
      (serialize   [_ v] (.encodeToString enc (nippy/freeze v)))
      (deserialize [_ s] (when s (nippy/thaw (.decode dec ^String s))))
      (serializeThrowable [_ t]
        (.encodeToString enc (nippy/freeze {:ex/class   (.getName (class t))
                                            :ex/message (ex-message t)
                                            :ex/data    (ex-data t)})))
      (deserializeThrowable [_ s]
        (when s
          (let [{:ex/keys [message data]} (nippy/thaw (.decode dec ^String s))]
            (ex-info (or message "DBOS workflow error") (or data {}))))))))

;; wire it in wherever you build config:
(dbos/create {:config {:app-name "my-app" :datasource ds :serializer (nippy-serializer)}
              :workflows [...]})
(client/create-client {:datasource ds :serializer (nippy-serializer)})
```


## DBOS Client

If you run a DBOS executor outside your main app process but you still want to dispatch workflows to it, use the client. A common setup: a lightweight worker process registers and runs the workflows, while your web app just enqueues them.

```clojure
(require '[dbos.client :as client])

(def a-client
  (client/create-client
   {:datasource db                         ; a javax.sql.DataSource, OR
    ;; :database-url "jdbc:postgresql://..." :db-user "..." :db-password "..."
    :schema "dbos"                          ; optional, match your executor's schema
    :serializer my-serializer               ; optional, but see below
    :application-name "my-app"              ; optional, scope to one app's rows
    :use-listen-notify? false}))            ; optional, LISTEN/NOTIFY wakeups (default false)

;; enqueue - the worker listening on :workflow/queue picks it up.
;; `client/enqueue-workflow!` is a thin delegate to `dbos.core/enqueue-workflow!`,
;; which takes a DBOSClient as well as a DBOS instance.
(client/enqueue-workflow! a-client :workflow/sync-db-with-remote
                          {:workflow/id "sync-user-john" :workflow/queue "my-queue"}
                          {:user-id "john-123"})

;; the client holds no running workflows, so just close it on shutdown
(.close a-client)
```

Things to know:

- **Point it at the same database** your executor uses - the client dispatches by writing rows into DBOS's tables, it doesn't call the executor directly.
- **Use the same serializer** you configured on the instance, so the input you enqueue deserializes correctly on the worker side.
- **A queue is required** when enqueuing (see [Workflow dispatch](#workflow-dispatch)).
- There's **no client-side registry**: the `(workflowName, className)` pair is derived from the workflow keyword, so a typo'd keyword doesn't fail here - it surfaces as a durable `NOT_FOUND` when the worker tries to run it. Like `dbos/enqueue-workflow!`, the client also accepts a String workflow name for name-only (non-Java) targets - see [Enqueuing by name](#enqueuing-by-name).
- `:application-name` scopes the client to one application's rows when several apps share a system database; without it the client sees every application's rows. Blank counts as absent.
- `:use-listen-notify?` makes the client wait for results/events via Postgres LISTEN/NOTIFY instead of polling. It defaults to `false`.
- The connection is opened **eagerly**: `create-client` reads the system schema version and throws if the database is unreachable or its DBOS schema is too old, rather than failing later with "relation does not exist".
- The client can also do read-side work: `retrieve-workflow` gets a derefable handle to an already-enqueued workflow by id, and the querying/event fns below accept a client too.

```clojure
(let [handle (client/retrieve-workflow a-client "sync-user-john")]

  @handle)   ; block for the result from another process
```

## Querying workflows

The read-side lives in `dbos.query` and works the same on a DBOS instance or a `DBOSClient` - pass whichever you have. Everything takes Clojure maps in and hands Clojure maps back.

```clojure
(require '[dbos.query :as query]
         '[dbos.constants :as const])

;; a single workflow's status by id, or nil if it doesn't exist
(query/get-workflow-status dbos-instance "sync-user-john")
;; => {:workflow-id "sync-user-john" :status "SUCCESS" :workflow-name "..." ...}

;; list with filters - returns a vector of status maps
(query/list-workflows dbos-instance
                      {:workflow-name "sync-db-with-remote"
                       :statuses [const/status-pending const/status-enqueued]
                       :workflow-id-prefix "sync-"
                       :limit 50
                       :sort-desc? true})

;; filter by DBOS application or by the schedule that started a workflow -
;; each takes a collection or a single string
(query/list-workflows dbos-instance
                      {:application-names ["my-app" "billing"]   ; or "my-app"
                       :schedule-names "nightly-cleanup"})        ; or ["nightly-cleanup" ...]

;; the recorded steps of one workflow, in execution order
(query/list-workflow-steps dbos-instance "sync-user-john")
;; => [{:function-id 0 :function-name "fetch from db" :output {...}
;;      :serialization "transit_json_verbose" :application-name "my-app" ...} ...]
```

Every list-style filter (`:workflow-ids`, `:statuses`, `:executor-ids`, `:application-names`, `:schedule-names`) takes one value or a collection. The single-value `:status` key still works but is deprecated: it merges into `:statuses`.

Status maps carry `:application-name` (the DBOS application that ran the workflow) and `:schedule-name` (nil unless a schedule started it; `apply-schedules!` names each schedule after its workflow keyword's name); step maps carry `:application-name` and `:serialization` (the format the step's checkpoint was written in - nil for a step that only starts a child). Version maps from `list-app-versions` / `get-latest-app-version` carry `:application-name` too.

Status strings and handy sets (`terminal-statuses`, `in-progress-statuses`, ...) live in `dbos.constants`, which is pure `.cljc` data - safe to share with a ClojureScript UI. `status-delayed` (`"DELAYED"`) is a workflow enqueued with `:workflow/delay` that isn't eligible to run yet; it's part of `in-progress-statuses` and `all-statuses`.

### Inspecting a whole workflow tree

When a workflow fans out, the interesting state is spread across the parent and all its children. `workflow-tree` walks that for you and hands back the whole execution as one value - the parent's status map plus `:steps`, with every child expanded in place, recursively:

```clojure
(clojure.pprint/pprint (query/workflow-tree dbos-instance "sync-all-users"))
;; =>
;; {:workflow-id "sync-all-users"
;;  :workflow-name "sync-all"
;;  :status "SUCCESS"
;;  :input [{:n 3}]
;;  :output {...}
;;  :steps [{:function-id 0 :function-name "gather-input" :output [1 2 3] ...}
;;          {:function-id 1 :function-name "sync-user"
;;           :child-workflow-id "sync-all-users|item-1"
;;           :child-workflow {:workflow-id "sync-all-users|item-1"
;;                            :status "SUCCESS"
;;                            :steps [...]}}   ; ... and so on, recursively
;;          ...]}
```

Inputs and outputs come back as real Clojure data - DBOS deserializes them with the serializer the instance or client was built with, so there is nothing to unwrap by hand.

Two things worth knowing about the shape:

- Awaiting a child records a **second** step (`DBOS.getResult`) pointing at the same child. The child is expanded once, at the step that started it; the awaiting step keeps just its `:child-workflow-id`.
- `workflow-sleep` is durable, so it shows up as a `DBOS.sleep` step whose output is the wake-up time.

Pass `{:max-depth n}` to stop expanding at a given depth (default 10); deeper steps keep `:child-workflow-id` but aren't expanded. It's one query per workflow in the tree, so it's a debugging tool - not something for a hot path.

## Cancelling & resuming workflows

`cancel-workflow!` and `resume-workflow!` manage in-flight or stuck workflows. Like the query fns, they work on either a DBOS instance or a `DBOSClient`, so you can drive them from the executor or from a different process:

```clojure
;; mark a running/enqueued workflow CANCELLED - it stops executing further
;; steps. Returns the id.
(dbos/cancel-workflow! dbos-instance "sync-user-john")

;; resume a cancelled (or otherwise paused) workflow from where it left off,
;; returning a derefable handle.
@(dbos/resume-workflow! dbos-instance "sync-user-john")

;; both accept a DBOSClient too, for out-of-process control
(dbos/cancel-workflow! a-client "sync-user-john")
```

## Events

Events are a durable key/value channel on a running workflow - the workflow publishes progress under a key, and anyone (a request handler, another process) reads the latest value back. Reporting progress to a UI is the classic use.

```clojure
;; INSIDE the workflow body - publish. Last write wins; it's durable and
;; idempotent under replay, so it doesn't need a step wrapper. Body-only:
;; set-event! throws from inside a step or outside a workflow.
(defn ingest [dbos {:keys [items]}]
  (dbos/set-event! dbos :progress {:done 0 :total (count items)})
  ;; ... do work ...
  (dbos/set-event! dbos :progress {:done (count items) :total (count items)})
  {:success true})

;; OUTSIDE the workflow - read the latest value (nil if nothing published yet).
;; Non-blocking; works with a DBOS instance or a DBOSClient.
(dbos/get-event dbos-instance "ingest-42" :progress)
;; => {:done 3 :total 10}
```

## Logging 

`dbos-clj` supports logging each step name through [trove](https://github.com/taoensso/trove) - a tiny 150 LoC logging facade. Trove defaults to a console backend; point it at whichever logging library you actually use:

```clojure
(require '[taoensso.trove :as trove]
         '[taoensso.trove.telemere :as trove-telemere])

(trove/set-log-fn! (trove-telemere/get-log-fn))
```

Trove ships a `get-log-fn` per backend - `taoensso.trove.telemere`, `.timbre`, `.slf4j`, `.mulog`, `.tools-logging`, `.console`. Note that `taoensso.trove.slf4j` sends trove's *own* calls out to SLF4J; to capture DBOS's internal Java logging you need an SLF4J provider on the classpath (e.g. `com.taoensso/telemere-slf4j`, logback), otherwise SLF4J drops it with a "No SLF4J providers were found" warning.

### Step context inside step bodies

`dbos-clj` knows which step it is running, but your logging backend doesn't - so a bare log call inside a step body can't tell you which step it came from:

```clojure
(defn call-api [method url]
  (t/log! {:id :api
           :level :info
           :msg "Calling api"
           :data {:method method :url url}})
  (http {:method method :url url}))

(defn my-cool-workflow [dbos _input]
  (dbos/run-step dbos "call-the-api"
    (call-api :post "/some-url")))   ; want call-api's log tagged with this step
```

Trove's context API closes that gap. `dbos-clj` binds `trove/*ctx*` to `{:workflow/step "call-the-api"}` around every step body, so any `trove/log!` made inside a step carries the step name for free.

To tag *native* backend calls too — a bare `t/log!`, a `μ/log`, an MDC-aware SLF4J layout — opt into trove's context bridge when you build your log-fn:

```clojure
;; Telemere
(trove/set-log-fn! (trove-telemere/get-log-fn {:bridge-ctx? true}))

;; μ/log
(trove/set-log-fn! (trove-mulog/get-log-fn {:bridge-ctx? true}))
```

`call-api` now logs with `:workflow/step "call-the-api"` attached, without knowing anything about DBOS.

The bridge is off by default, so nothing is injected into your backend's own context unless you ask for it. It is supported by the Telemere, Timbre, μ/log and SLF4J (MDC-capable provider) backends.

## Upgrading from 0.7 (DBOS 1.0 → 1.1)

0.8.0 moves from `dbos-transact-java` 1.0.0 to 1.1.1 (release notes: [1.1.0](https://github.com/dbos-inc/dbos-transact-java/releases/tag/1.1.0), [1.1.1](https://github.com/dbos-inc/dbos-transact-java/releases/tag/1.1.1)). What matters when you roll it out:

**Rolling upgrade.** DBOS 1.1 reads the new payload/debouncer formats but still writes the old ones, so 0.8 executors can run alongside 0.7 ones during a rollout. 0.9 (DBOS 1.2) can *not* run alongside 0.7 - finish moving the fleet to 0.8 first (see [Compatibility](#compatibility)).

**Database & operations**

- **System DB migrations** now go up to **112**. With `:migrate? true` DBOS runs them on launch; otherwise run them with `dbosctl migrate`. `transact-cli` is gone - use `dbosctl`.
- **App version.** The computed application version now includes the application name ([DBOS #471](https://github.com/dbos-inc/dbos-transact-java/pull/471)). dbos-clj already tells you to set `:app-version` by hand; if you didn't, every executor computes a new version anyway, so plan the upgrade like a version change.
- **Recovery re-enqueues.** A `PENDING` workflow whose executor is gone goes back to `ENQUEUED` (on DBOS's internal queue if it had none) and any executor may pick it up. Executors managed by Conductor don't self-recover at launch.
- Workflows with **no app version** are dequeued only by executors running the latest version.
- **Validation.** A negative `:workflow/priority` is now rejected, and registering a queue with only half a rate limit throws.
- **Several apps can share one system database**, told apart by their application name. Registering a queue, schedule or version owned by another application throws `DBOSApplicationNameConflictException`. Rows written before 1.1 have a NULL application and are visible to every application. Filter with `:application-names` in [`list-workflows`](#querying-workflows); target another app with `:workflow/application-name` when [enqueuing](#enqueuing-by-name).
- **Step checkpoints record their serialization format**: `:serialization` on step maps is now e.g. `"transit_json_verbose"` instead of nil (steps that only start a child stay nil) - [DBOS #484](https://github.com/dbos-inc/dbos-transact-java/pull/484).
- **Scheduled workflows always use the application's serializer** - Conductor triggers/backfills used to ignore the configured one ([DBOS #523](https://github.com/dbos-inc/dbos-transact-java/issues/523), [#525](https://github.com/dbos-inc/dbos-transact-java/pull/525)).
- **Conductor export/import keeps transit payloads byte-for-byte** (DBOS 1.1.1, [#582](https://github.com/dbos-inc/dbos-transact-java/pull/582)).

**DBOSClient**

- `useListenNotify` now defaults to `false` (before 1.1 the setting never took effect). Opt in with `:use-listen-notify? true` on `create-client`.
- The client checks the system DB schema version on connect, so pointing it at an unmigrated database gives a clear error instead of "relation does not exist".

**dbos-clj API changes you may hit**

- `->enqueue-options` now returns a `dev.dbos.transact.EnqueueOptions` (was `DBOSClient$EnqueueOptions`, now deprecated in DBOS - a pre-built one is still accepted by `client/enqueue-workflow!`), and it now requires `:queue`.
- The `EnqueueOptions` that `->enqueue-options` returns reports `.timeout()` as a `Timeout`, where the legacy `DBOSClient$EnqueueOptions` reported a `Duration` - only matters if you read it back from the options object (`StartWorkflowOptions.timeout()` already returned a `Timeout` in DBOS 1.0).
- Status, step and version maps gained keys (`:application-name`, `:schedule-name`), so whole-map comparisons in tests need updating - compare with `select-keys`.
- `dbos.constants` sets (`in-progress-statuses`, `all-statuses`) now include `"DELAYED"`.
- New `:error/type` values: `:dbos.core/invalid-options` (wrong pre-built options for the call) and `:dbos.core/invalid-workflow-target`. The client keeps `:dbos.client/missing-queue`.


## AI agent skill

The repo ships an [agent skill](skills/dbos-clj-workflows/) for AI coding assistants that support the skills format (Claude Code, ECA, etc.). It teaches an agent the durable-execution mental model, the step rules, dispatch options, and the common patterns (fan-out, schedules, client/worker splits) so it writes correct workflows on the first pass.

Point your assistant's skill directory at it, or copy it in:

```bash
cp -r skills/dbos-clj-workflows ~/.claude/skills/
```

## Development

```bash
bb dev
```

Starts a Postgres container, waits for it, and opens an nREPL on **7899** with the `:dev` and `:test` aliases. If something is already listening on the Postgres port it's left alone (force either way with `DBOS_DOCKER_COMPOSE=true/false`).

Postgres is published on **54329**, not 5432 — that one is usually already taken by another project. `docker/init-db.dev.sql` creates a `dbos` / `dbos` account owning two databases:

| Database        | Purpose                                     |
|-----------------|---------------------------------------------|
| `dbos_clj_dev`  | scratch database for REPL experiments       |
| `dbos_clj_test` | throwaway database for the integration suite |

The account owns them outright because DBOS creates and migrates its own schema on launch.

### Tests

```bash
bb test                       # everything, needs the dev Postgres
bb test --no-capture-output   # same, but show logs for passing tests too
bb test --focus my-test       # extra args go straight to kaocha
```

`bin/kaocha` loads `.env`, so the tests find the same database as the REPL with no manual setup. Variables already set win, which is how CI points the same code at its own service container.

### Logs

`dev.clj`-style wiring lives in `dbos.dev-logging` (under `test/`, so it's on the classpath for both the REPL and the test runner). It is installed automatically by `dev/user.clj` in the REPL, and by a kaocha `pre-load` hook for tests. It does two things:

- points **trove** — the facade the library logs steps through — at Telemere with `{:bridge-ctx? true}`, so you see a `:step/start` signal per step, and any `t/log!` inside a step body inherits `:workflow/step` as context;
- adds `telemere-slf4j`, an SLF4J provider, so DBOS's **internal Java logs** land in the same stream instead of being dropped with a "No SLF4J providers were found" warning.

Both are dev/test only — a library must never ship a logging backend.

Note that kaocha captures output and only prints it for failing tests, so pass `--no-capture-output` when you want to watch steps go by.

### Releasing

```bash
bb tag 0.3.0        # promote the changelog, bump the README, commit, tag and push
bb release          # build and deploy to Clojars (token read from 1Password)
bb changelog-entry  # print a release's notes, for pasting into a GitHub release
```

`bb tag` refuses to run on a dirty working tree, an existing tag, or an empty `## [Unreleased]` section, so a half-prepared release can't get out. It's deliberately separate from `bb release`: a botched tag never becomes a botched deploy. The logic lives in `scripts/make.clj`.

### Other tasks

```bash
bb db:up      # start Postgres on its own
bb db:down    # stop it, keeping data
bb db:reset   # wipe it and re-run docker/init-db.dev.sql
bb db:psql    # psql shell on the dev database
```

### Configuration

Everything lives in `.env` (committed — throwaway local credentials, not secrets), read by launchpad, docker compose and `bin/kaocha` alike. Override it without touching the file, lowest priority first:

1. `.env.local`
2. `deps.local.edn`, as `{:launchpad/options {:dev/env {"DBOS_PG_PORT" "55432"}}}`

Both are gitignored. `.env.local` is also live-watched by launchpad. Note that docker compose only reads `.env`, so if you move the *port* elsewhere, pass it explicitly (`DBOS_PG_PORT=… bb db:up`).

## Acknowledgments

`dbos-clj` is a thin Clojure wrapper over [DBOS Transact](https://github.com/dbos-inc/dbos-transact-java). All the hard durable-execution machinery - the workflow engine, crash recovery, queues, scheduling, events, and Postgres-backed persistence - is theirs; this library only adds Clojure ergonomics (plain-data options, macros, a Transit serializer, and derefable handles) on top. Huge thanks to the [DBOS](https://www.dbos.dev/) team for building and open-sourcing it.

The default serializer is built on [Transit](https://github.com/cognitect/transit-clj) - thanks to Cognitect (now part of [Nubank](https://nubank.com.br/)) for the format and the Clojure implementation, which is what keeps the persisted workflow data human-readable and round-tripping as real Clojure values.

