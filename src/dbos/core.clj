(ns dbos.core
  (:require
   [clojure.string :as str]
   [dbos.serializer :as serializer]
   [taoensso.trove :as trove])
  (:import
   (dev.dbos.transact DBOS DBOSClient DBOSClient$EnqueueOptions EnqueueOptions
                      StartWorkflowOptions)
   (dev.dbos.transact.config DBOSConfig)
   (dev.dbos.transact.execution ThrowingRunnable ThrowingSupplier)
   (dev.dbos.transact.internal DBOSIntegration)
   (dev.dbos.transact.workflow Queue QueueName StepOptions Timeout VersionInfo
                               WorkflowHandle WorkflowSchedule)
   (java.time Duration Instant)))

(defn- non-blank
  ;; Guards the option-record ctors, which throw on EMPTY strings.
  [s]
  (when-not (str/blank? s) s))

;; -- Step execution -----------------------------------------------------------

(defn step-display-name
  [step]
  (cond
    (string? step) step
    (map? step) (:name step)
    (instance? StepOptions step) (.name ^StepOptions step)
    :else
    (throw (ex-info "Invalid step provider. Must be string, map or StepOptions instance"
                    {:step step}))))

(defn ->step-options
  "Build a StepOptions from a step-name string, an options map, or a pre-built
  StepOptions (passed through). Map keys: :name (required), :max-attempts,
  :retry-interval (Duration), :backoff-rate (double), :retry? (predicate fn of
  Throwable -> boolean)."
  ^StepOptions
  [x]
  (cond
    (instance? StepOptions x) x

    (or (string? x) (map? x))
    (let [{:keys [max-attempts retry-interval backoff-rate retry?]} (when (map? x) x)
          step-name (non-blank (if (map? x) (:name x) x))]
      (when-not step-name
        (throw (ex-info "step :name is required and must be a non-blank string"
                        {:step x})))
      (cond-> (StepOptions. ^String step-name)
        max-attempts   (.withMaxAttempts (int max-attempts))
        retry-interval (.withRetryInterval ^Duration retry-interval)
        backoff-rate   (.withBackoffRate (double backoff-rate))
        retry?         (.withShouldRetry
                        (reify java.util.function.Predicate
                          (test [_ t] (boolean (retry? t)))))))

    :else (throw (ex-info "step must be a name string, options map, or StepOptions"
                          {:step x}))))

(defn- run-in-step-ctx
  [step thunk]
  (let [step-name (step-display-name step)]
    (trove/with-ctx+ {:workflow/step step-name}
      (trove/with-ctx-bridge
        (trove/log! {:level :info :id :step/start :msg "Step start"})
        (thunk)))))

(defn execute-step
  "Run a value-returning step via DBOS (result persisted). Redef seam for tests.

  Pass `::passthrough` instead of a DBOS instance to run the step body inline (REPL/dev
  mode): no durability and no retries (failures throw immediately), but the
  step options are still validated eagerly via `->step-options`."
  [dbos step thunk]
  (if (= dbos ::passthrough)
    (do (->step-options step) ; surface invalid steps in passthrough, like normal execution does
        (run-in-step-ctx step thunk))
    (.runStep ^DBOS dbos
              ^ThrowingSupplier (reify ThrowingSupplier
                                  (execute [_]
                                    (run-in-step-ctx step thunk)))
              ^StepOptions (->step-options step))))

(defn execute-do-step!
  "Run a side-effect-only step via DBOS (result NOT persisted). Redef seam for tests.

  Pass `::passthrough` instead of a DBOS instance to run the step body inline (REPL/dev
  mode): no durability and no retries (failures throw immediately), but the
  step options are still validated eagerly via `->step-options`. Returns nil in
  both modes."
  [dbos step thunk]
  (if (= dbos ::passthrough)
    (do (->step-options step) ; surface invalid steps in passthrough, like normal execution does
        (run-in-step-ctx step thunk)
        nil)
    (.runStep ^DBOS dbos
              ^ThrowingRunnable (reify ThrowingRunnable
                                  (execute [_]
                                    (run-in-step-ctx step thunk)
                                    nil))
              ^StepOptions (->step-options step))))

(defmacro run-step
  "Run a workflow step that RETURNS a value (persisted for durable replay).
  `step` is a name string, or an options map for retries (see `->step-options`),
  or a pre-built StepOptions.

  Pass `:dbos.core/passthrough` as `dbos` to run the body inline for REPL-driven
  development: no durability, no retries, options still validated."
  [dbos step & body]
  `(execute-step ~dbos ~step (fn [] ~@body)))

(defmacro do-step!
  "Run a workflow step for SIDE-EFFECTS only; result NOT persisted.
  `step` is a name string, or an options map for retries (see `->step-options`),
  or a pre-built StepOptions.

  Pass `:dbos.core/dev` as `dbos` to run the body inline for REPL-driven
  development: no durability, no retries, options still validated."
  [dbos step & body]
  `(execute-do-step! ~dbos ~step (fn [] ~@body)))

(comment
  ;; `::dbos` stands in for a live instance — fine here because
  ;; `execute-do-step!` is the redef seam (see dbos.core-test).
  (do-step! ::dbos {:name "Hello"} (prn 1)))

(defn workflow-sleep
  "Durably sleep the current workflow — the wake-up time is persisted, not the
  thread, so it survives restarts.

  With `:dbos.core/passthrough` passed as `dbos` param, this is a plain (non-durable)
  `Thread/sleep` of the same duration, logged so long REPL sleeps are visible."
  [dbos ^Duration duration]
  (if (= dbos ::passthrough)
    (do (trove/log! {:level :info
                     :id :workflow/dev-sleep
                     :msg "Dev-mode sleep (not durable)"
                     :data {:duration duration}})
        (Thread/sleep (.toMillis duration)))
    (.sleep ^DBOS dbos duration)))

;; -- Events (generic key/value channel; progress is one use) ------------------

(defn set-event!
  "Publish `value` under `event-key` on the running workflow (generic key/value
  channel). Body-only. Last write wins; durable and idempotent under replay.

  With `::dev` the event is only logged (nothing is persisted); returns nil in
  both modes."
  [dbos event-key value]
  (if (= dbos ::passthrough)
    (do (trove/log! {:level :info :id :workflow/dev-set-event
                     :msg "Dev-mode set-event! (not persisted)"
                     :data {:event-key event-key :value value}})
        nil)
    (.setEvent ^DBOS dbos (name event-key) value)))

(defn get-event
  "Read the latest value under `event-key` for `workflow-id`, or nil. Call from
  OUTSIDE a workflow; non-blocking. `dbos-or-client` is a DBOS or a DBOSClient."
  [dbos-or-client workflow-id event-key]
  (-> (if (instance? DBOSClient dbos-or-client)
        (.getEvent ^DBOSClient dbos-or-client workflow-id (name event-key) Duration/ZERO)
        (.getEvent ^DBOS dbos-or-client workflow-id (name event-key) Duration/ZERO))
      (.orElse nil)))

;; -- Options builders ---------------------------------------------------------

(defn- ->timeout
  "Coerce a timeout value to a Timeout: a Duration (explicit timeout), `:none`
  (explicitly no timeout), `:inherit` (inherit the parent workflow's timeout),
  or a Timeout instance (passed through)."
  ^Timeout
  [x]
  (cond
    (instance? Timeout x) x
    (instance? Duration x) (Timeout/of ^Duration x)
    (= :none x) (Timeout/none)
    (= :inherit x) (Timeout/inherit)
    :else (throw (ex-info "timeout must be a Duration, :none, :inherit or a Timeout instance"
                          {:timeout x}))))

(defn ->start-options
  "Build StartWorkflowOptions from a map (or pass a pre-built
  StartWorkflowOptions straight through unchanged):
  - `:workflow-id` - The id for the workflow instance,
  - `:queue` (name, optional),
  - `:timeout` - a Duration, `:none` (explicitly no timeout), `:inherit`
    (inherit the parent workflow's timeout) or a Timeout instance,
  - `:deduplication-id` (optional) - ID used to deduplicate the workflow. Separate than `:workflow-id`,
  - `:priority` (int, lower runs first),
  - `:delay` (Duration),
  - `:app-version` (String) - pin the workflow to a specific application version,
  - `:deadline` (Instant),
  - `:queue-partition-key` (String)."
  ^StartWorkflowOptions
  [x]
  (if (instance? StartWorkflowOptions x)
    x
    (let [{:keys [workflow-id queue timeout deduplication-id priority
                  app-version deadline queue-partition-key]
           delay-duration :delay} x]
      (cond-> (StartWorkflowOptions.)
        workflow-id (.withWorkflowId ^String workflow-id)
        queue (.withQueue ^String queue)
        timeout (.withTimeout (->timeout timeout))
        deduplication-id (.withDeduplicationId ^String deduplication-id)
        priority (.withPriority (int priority))
        delay-duration (.withDelay ^Duration delay-duration)
        app-version (.withAppVersion ^String app-version)
        deadline (.withDeadline ^Instant deadline)
        queue-partition-key (.withQueuePartitionKey ^String queue-partition-key)))))

(defn- queue-name
  [queue]
  (cond
    (nil? queue) nil
    (string? queue) queue
    (instance? Queue queue) (.name ^Queue queue)
    (instance? QueueName queue) (.value ^QueueName queue)
    :else (throw (ex-info "queue must be a name string, a Queue or a QueueName instance"
                          {:queue queue}))))

(defn ->enqueue-options
  "Build an EnqueueOptions (for `enqueue-workflow!`, here or via the client)
  from a map, or pass a pre-built EnqueueOptions straight through unchanged. A
  pre-built legacy DBOSClient$EnqueueOptions is also passed through, but that
  class is deprecated in DBOS — prefer EnqueueOptions. Map keys:
  - `:workflow-name` (required),
  - `:class-name` - the DBOS className the worker registered under (nil for a
    name-only target),
  - `:queue` (required) - a name string, a Queue or a QueueName instance, the
    same forms `:workflow/queue` accepts. Throws ex-info with :error/type
    :dbos.core/invalid-options when missing,
  - `:workflow-id` - The id for the workflow instance,
  - `:timeout` - a Duration, `:none` (explicitly no timeout), `:inherit`
    (inherit the parent workflow's timeout) or a Timeout instance,
  - `:deduplication-id` (optional) - ID used to deduplicate the workflow. Separate than `:workflow-id`,
  - `:priority` (int, lower runs first),
  - `:delay` (Duration),
  - `:app-version` (String) - pin the workflow to a specific application version,
  - `:deadline` (Instant) - can't be combined with an explicit `:timeout` (a
    Duration or `Timeout/of`): throws ex-info with :error/type
    :dbos.core/invalid-options. `:none` and `:inherit` are fine,
  - `:queue-partition-key` (String),
  - `:application-name` (String) - the DBOS application the workflow belongs
    to, when several apps share one system database.

  The (:workflow-name, :class-name) pair typically comes from
  `workflow-identity`, so enqueue targets the exact (workflowName, className)
  the worker registered under."
  [x]
  (if (or (instance? EnqueueOptions x)
          (instance? DBOSClient$EnqueueOptions x))
    x
    (let [{:keys [workflow-name class-name queue workflow-id timeout
                  deduplication-id priority app-version deadline
                  queue-partition-key application-name]
           delay-duration :delay} x
          queue-str (queue-name queue)]
      (when-not queue-str
        (throw (ex-info "->enqueue-options requires a :queue"
                        {:error/type ::invalid-options
                         :options x})))
      ;; DBOS' EnqueueOptions record rejects an explicit timeout together with
      ;; a deadline (a raw IllegalArgumentException); surface it as ex-info
      ;; like every other validation here. :none and :inherit are fine.
      (when (and deadline timeout
                 (not (contains? #{(Timeout/none) (Timeout/inherit)}
                                 (->timeout timeout))))
        (throw (ex-info "an explicit :timeout (a Duration) can't be combined with a :deadline - use :none or :inherit, or drop one of them"
                        {:error/type ::invalid-options
                         :timeout timeout
                         :deadline deadline})))
      (cond-> (EnqueueOptions. ^String workflow-name ^String class-name
                               (QueueName. ^String queue-str))
        workflow-id (.withWorkflowId ^String workflow-id)
        timeout (.withTimeout (->timeout timeout))
        deduplication-id (.withDeduplicationId ^String deduplication-id)
        priority (.withPriority (int priority))
        delay-duration (.withDelay ^Duration delay-duration)
        app-version (.withAppVersion ^String app-version)
        deadline (.withDeadline ^Instant deadline)
        queue-partition-key (.withQueuePartitionKey ^String queue-partition-key)
        application-name (.withApplicationName ^String application-name)))))

(defn ->workflow-opts
  "Normalize the id-or-opts arg accepted by `start-workflow!` /
  `enqueue-workflow!` into the internal options map the builders take. Accepts:
  - a bare workflow-id string,
  - a pre-built StartWorkflowOptions, EnqueueOptions or (deprecated)
    DBOSClient$EnqueueOptions (returned wrapped as `{:dbos.core/built <obj>}`
    so callers can forward it verbatim), or
  - a map keyed with :workflow/id, :workflow/queue (name string, Queue or
    QueueName instance), :workflow/timeout (a Duration, :none for explicitly
    no timeout, :inherit to inherit the parent workflow's timeout, or a Timeout
    instance), :workflow/deduplication-id,
    :workflow/priority, :workflow/delay, :workflow/app-version (a String or the
    keyword sentinel :latest, passed through unresolved), :workflow/deadline
    (Instant), :workflow/queue-partition-key, :workflow/application-name
    (enqueue-only: honoured by `->enqueue-options`, ignored by
    `->start-options` since StartWorkflowOptions has no application name).

  Blank string values become nil (absent) rather than reaching the option
  record ctors, which throw on empty strings.

  A pre-built options object is forwarded VERBATIM: :workflow/app-version
  :latest resolution and the blank-string guards do NOT apply to it — bake in
  `withAppVersion` yourself. Omitting the id (nil or {}) autogenerates a random
  UUID (loses idempotent de-dup)."
  [id-or-opts]
  (cond
    (or (instance? StartWorkflowOptions id-or-opts)
        (instance? EnqueueOptions id-or-opts)
        (instance? DBOSClient$EnqueueOptions id-or-opts))
    {::built id-or-opts}

    (string? id-or-opts)
    {:workflow-id (non-blank id-or-opts)}

    :else
    (let [{:workflow/keys [id queue timeout deduplication-id priority
                           app-version deadline queue-partition-key
                           application-name]
           delay-duration :workflow/delay} id-or-opts]
      {:workflow-id (non-blank id)
       :queue (non-blank (queue-name queue))
       :timeout timeout
       :deduplication-id (non-blank deduplication-id)
       :priority priority
       :delay delay-duration
       :app-version (if (= :latest app-version)
                      :latest
                      (non-blank app-version))
       :deadline deadline
       :queue-partition-key (non-blank queue-partition-key)
       :application-name (non-blank application-name)})))

;; -- Application-version targeting --------------------------------------------

(defprotocol AppVersioned
  "App-version accessors for both a DBOS instance and a DBOSClient."
  ;; Lets a plain map carry an impl in its metadata, so stubs survive a REPL
  ;; reload — a reify is bound to the interface of the defprotocol that
  ;; compiled it. DBOS/DBOSClient still take the direct interface path.
  :extend-via-metadata true
  (-get-latest-app-version [this])
  (-list-app-versions [this])
  (-set-latest-app-version! [this version-id]))

(extend-protocol AppVersioned
  DBOS
  (-get-latest-app-version [this] (.getLatestApplicationVersion ^DBOS this))
  (-list-app-versions [this] (.listApplicationVersions ^DBOS this))
  (-set-latest-app-version! [this version-id]
    (.setLatestApplicationVersion ^DBOS this ^String version-id))

  DBOSClient
  (-get-latest-app-version [this] (.getLatestApplicationVersion ^DBOSClient this))
  (-list-app-versions [this] (.listApplicationVersions ^DBOSClient this))
  (-set-latest-app-version! [this version-id]
    (.setLatestApplicationVersion ^DBOSClient this ^String version-id)))

(defprotocol WorkflowControl
  "cancel/resume, satisfied by both DBOS and DBOSClient."
  (-cancel-workflow! [this workflow-id])
  (-resume-workflow! [this workflow-id]))

(extend-protocol WorkflowControl
  DBOS
  (-cancel-workflow! [this id] (.cancelWorkflow ^DBOS this ^String id))
  (-resume-workflow! [this id] (.resumeWorkflow ^DBOS this ^String id))
  DBOSClient
  (-cancel-workflow! [this id] (.cancelWorkflow ^DBOSClient this ^String id))
  (-resume-workflow! [this id] (.resumeWorkflow ^DBOSClient this ^String id)))

(defn version-info->map
  [^VersionInfo vi]
  (when vi
    {:version-id (.versionId vi)
     :version-name (.versionName vi)
     :version-timestamp (.versionTimestamp vi)
     :created-at (.createdAt vi)
     :application-name (.applicationName vi)}))

(defn get-latest-app-version
  "Latest application version as a map (or nil). `dbos-or-client` is a DBOS or a
  DBOSClient."
  [dbos-or-client]
  (version-info->map (-get-latest-app-version dbos-or-client)))

(defn list-app-versions
  "Vector of known application-version maps. `dbos-or-client` is a DBOS or a
  DBOSClient."
  [dbos-or-client]
  (mapv version-info->map (-list-app-versions dbos-or-client)))

(defn set-latest-app-version!
  "Pin `version-id` as the latest application version, returning it. Overrides
  DBOS's normal version pinning."
  [dbos-or-client version-id]
  (-set-latest-app-version! dbos-or-client version-id)
  version-id)

(defn resolve-app-version
  ;; nil -> nil; :latest -> current latest version-id (nil when none, best-effort);
  ;; string -> itself; else throws.
  [dbos-or-client v]
  (cond
    (nil? v) nil
    (= :latest v) (when-let [vi (-get-latest-app-version dbos-or-client)]
                    (.versionId ^VersionInfo vi))
    (string? v) v
    :else (throw (ex-info ":workflow/app-version must be a string or :latest"
                          {:workflow/app-version v}))))

;; -- Handles + identity -------------------------------------------------------

(defn add-derefable
  "Wrap a WorkflowHandle so @handle blocks and returns the (deserialized)
  result."
  ^WorkflowHandle
  [^WorkflowHandle handle]
  (reify
    clojure.lang.IDeref
    (deref [_] (.getResult handle))

    WorkflowHandle
    (workflowId [_] (.workflowId handle))
    (getResult [_] (.getResult handle))
    (getStatus [_] (.getStatus handle))))

(defn cancel-workflow!
  "Cancel a workflow by id. `dbos-or-client` is a DBOS or a DBOSClient. Returns the id."
  [dbos-or-client workflow-id]
  (-cancel-workflow! dbos-or-client workflow-id)
  workflow-id)

(defn resume-workflow!
  "Resume a previously-cancelled/paused workflow by id, returning a deref-able
  WorkflowHandle. `dbos-or-client` is a DBOS or a DBOSClient."
  ^WorkflowHandle
  [dbos-or-client workflow-id]
  (add-derefable (-resume-workflow! dbos-or-client workflow-id)))

(defn workflow-identity
  "Split a workflow keyword into {:wf-name <name> :class-name <namespace>} — the
  (workflowName, className) DBOS registers and looks up by. Shared by
  registration and lookup so the two can't drift."
  [wf-key]
  {:wf-name (name wf-key)
   :class-name (namespace wf-key)})

(defn workflow-id
  "Id of the currently executing workflow (ambient thread-local); nil outside a
  workflow body."
  []
  (DBOS/workflowId))

;; -- Enqueueing (DBOS instance or DBOSClient) ---------------------------------

(defprotocol WorkflowEnqueuer
  "The enqueue step of `enqueue-workflow!`, satisfied by both DBOS and
  DBOSClient. `opts` is what `resolve-enqueue-options` built."
  ;; Metadata extension for the same reason as AppVersioned: plain-map stubs
  ;; that survive a REPL reload.
  :extend-via-metadata true
  (-enqueue-workflow! [this opts args]
    "Enqueue with the resolved `opts` and the Object[] `args`; returns the
    raw WorkflowHandle.")
  (-missing-queue-type [this]
    "The :error/type thrown when an enqueue has no queue."))

(extend-protocol WorkflowEnqueuer
  DBOS
  (-enqueue-workflow! [this opts args]
    (when (instance? DBOSClient$EnqueueOptions opts)
      (throw (ex-info "DBOSClient$EnqueueOptions is client-only (and deprecated) - pass an EnqueueOptions or an options map"
                      {:error/type ::invalid-options
                       :options opts})))
    ;; Inside a workflow body DBOS records this as a parent step, which is what
    ;; makes the enqueue replay-safe.
    (.enqueueWorkflow ^DBOS this ^EnqueueOptions opts ^objects args))
  (-missing-queue-type [_] ::missing-queue)

  DBOSClient
  (-enqueue-workflow! [this opts args]
    (if (instance? DBOSClient$EnqueueOptions opts)
      ;; Legacy (deprecated) overload, kept for pre-built legacy options.
      (.enqueueWorkflow ^DBOSClient this ^DBOSClient$EnqueueOptions opts ^objects args)
      (.enqueueWorkflow ^DBOSClient this ^EnqueueOptions opts ^objects args)))
  (-missing-queue-type [_] :dbos.client/missing-queue))

(defn- enqueue-target
  "Resolve an enqueue target to its `{:wf-name .. :class-name ..}` identity: a
  namespaced keyword maps via `workflow-identity`, as everywhere else; a
  non-blank String is a name-only target (no :class-name), for workflows
  registered by SDKs that look workflows up by name alone. Anything else throws
  ex-info with :error/type :dbos.core/invalid-workflow-target."
  [wf-target]
  (cond
    (qualified-keyword? wf-target) (workflow-identity wf-target)
    (non-blank (when (string? wf-target) wf-target)) {:wf-name wf-target}
    :else (throw (ex-info "workflow target must be a namespaced keyword or a non-blank workflow name string"
                          {:error/type ::invalid-workflow-target
                           :workflow/target wf-target}))))

(defn ^:no-doc resolve-enqueue-options
  "Build the options `enqueue-workflow!` hands to DBOS: validate `wf-target`
  (see `enqueue-workflow!`), normalize `id-or-opts` via `->workflow-opts`,
  require a queue (throwing ex-info whose :error/type comes from
  `-missing-queue-type` on `dbos-or-client`: :dbos.core/missing-queue for a
  DBOS, :dbos.client/missing-queue for a DBOSClient), resolve
  :workflow/app-version :latest against `dbos-or-client`, and build an
  EnqueueOptions.

  A pre-built EnqueueOptions or legacy DBOSClient$EnqueueOptions is returned
  verbatim; a pre-built StartWorkflowOptions can't be enqueued and throws
  ex-info with :error/type :dbos.core/invalid-options."
  [dbos-or-client wf-target id-or-opts]
  (let [{:keys [wf-name class-name]} (enqueue-target wf-target)
        {built ::built :keys [workflow-id queue] :as opts} (->workflow-opts id-or-opts)]
    (cond
      (instance? StartWorkflowOptions built)
      (throw (ex-info "StartWorkflowOptions can't be used to enqueue a workflow - pass an EnqueueOptions or an options map"
                      {:error/type ::invalid-options
                       :workflow/target wf-target
                       :options built}))

      built built

      (nil? queue)
      (throw (ex-info "enqueue-workflow! requires a queue - set :workflow/queue"
                      {:error/type (-missing-queue-type dbos-or-client)
                       :workflow/key wf-target
                       :workflow/id workflow-id}))

      :else
      (->enqueue-options
       (-> opts
           (assoc :workflow-name wf-name
                  :class-name class-name)
           (update :app-version #(resolve-app-version dbos-or-client %)))))))

;; -- Configuration ------------------------------------------------------------

(defn dbos-config
  "Build a DBOSConfig from a plain map. :app-name plus a database source are
  required; everything else is optional and generalizes both consumers.

  Provide the database either as a ready DataSource, or as a JDBC url that
  DBOS opens itself:

  - :datasource     any `javax.sql.DataSource` DBOS persists to (e.g. a
                    HikariCP pool)
  - :database-url   a JDBC url (alternative to :datasource)
  - :db-user        optional db user, paired with :database-url
  - :db-password    optional db password, paired with :database-url
  - :migrate?       optional; let DBOS create/upgrade its system schema

  Everything else:
  - :app-name       DBOS application name (required)
  - :serializer     a DBOSSerializer; defaults to the transit serializer with
                    no injected handlers (see dbos.serializer). Pass one built
                    with your app-wide transit handlers for java.time fidelity.
  - :app-version    optional app version string
  - :executor-id    optional executor id (defaults to DBOS's own)
  - :schema         optional database schema name
  - :listen-queues  optional seq of queue names this executor listens to

  Admin HTTP server (independent knobs, mirroring DBOS's own config):
  - :admin-server?      optional; enable the DBOS admin HTTP server
  - :admin-server-port  optional int; the admin server port (only applies when
                        the admin server is enabled; DBOS defaults it otherwise)

  Other runtime knobs (all optional):
  - :scheduler-polling-interval  a `java.time.Duration` for how often the
                                 scheduler polls for due scheduled workflows
  - :use-listen-notify?          boolean; use Postgres LISTEN/NOTIFY for queue
                                 wakeups (DBOS enables this by default)
  - :enable-patching?            boolean; toggle DBOS workflow patching support
  - :database-polling-concurrency
                                 int; how many concurrent database polls DBOS
                                 may run (DBOS picks a default when unset)
  - :notification-coalesce-interval
                                 a `java.time.Duration` over which DBOS
                                 coalesces LISTEN/NOTIFY wakeups (DBOS default
                                 10ms; below the 1ms minimum DBOS throws
                                 IllegalArgumentException)
  - :conductor                   optional {:domain .. :api-key ..
                                 :executor-metadata {..}} for DBOS Conductor"
  ^DBOSConfig
  [{:keys [datasource database-url db-user db-password migrate?
           app-name app-version executor-id serializer
           schema listen-queues admin-server? admin-server-port
           scheduler-polling-interval use-listen-notify? enable-patching?
           database-polling-concurrency notification-coalesce-interval
           conductor]}]
  (cond-> (-> (DBOSConfig/defaults app-name)
              (.withSerializer (or serializer (serializer/transit-serializer))))
    datasource               (.withDataSource ^javax.sql.DataSource datasource)
    database-url             (.withDatabaseUrl ^String database-url)
    db-user                  (.withDbUser ^String db-user)
    db-password              (.withDbPassword ^String db-password)
    (some? migrate?)         (.withMigrate (boolean migrate?))
    executor-id              (.withExecutorId ^String executor-id)
    app-version              (.withAppVersion ^String app-version)
    schema                   (.withDatabaseSchema ^String schema)
    (seq listen-queues)      (.withListenQueues ^"[Ljava.lang.String;" (into-array String listen-queues))
    admin-server?            (.withAdminServer true)
    admin-server-port        (.withAdminServerPort (int admin-server-port))
    scheduler-polling-interval (.withSchedulerPollingInterval ^Duration scheduler-polling-interval)
    (some? use-listen-notify?) (.withUseListenNotify (boolean use-listen-notify?))
    (some? enable-patching?) (.withEnablePatching (boolean enable-patching?))
    database-polling-concurrency (.withDatabasePollingConcurrency
                                  (Integer/valueOf (int database-polling-concurrency)))
    notification-coalesce-interval (.withNotificationCoalesceInterval
                                    ^Duration notification-coalesce-interval)
    (:domain conductor)      (.withConductorDomain ^String (:domain conductor))
    (:api-key conductor)     (.withConductorKey ^String (:api-key conductor))
    (:executor-metadata conductor) (.withConductorExecutorMetadata
                                    ^java.util.Map (:executor-metadata conductor))))

;; -- Workflow definition validation (pure Clojure, no Malli) ------------------

(defn workflow-definition-errors
  "Return a vector of human-readable problems with a workflow definition,
  or nil when it's valid. Pure Clojure — no schema library.

  A workflow definition is a map:
  - :workflow/key                  namespaced keyword (required)
  - :workflow/fn                   fn of [dbos input] (required)
  - :workflow/max-recovery-attempts optional integer
  - :workflow/schedule             optional {:cron string} with an optional
                                   :queue string"
  [{wf-key :workflow/key
    wf-fn :workflow/fn
    max-attempts :workflow/max-recovery-attempts
    schedule :workflow/schedule
    :as definition}]
  (not-empty
   (cond-> []
     (not (map? definition))
     (conj "definition must be a map")

     (not (and (keyword? wf-key) (namespace wf-key)))
     (conj ":workflow/key must be a namespaced keyword")

     (not (fn? wf-fn))
     (conj ":workflow/fn must be a function of [dbos input]")

     (and (some? max-attempts) (not (int? max-attempts)))
     (conj ":workflow/max-recovery-attempts must be an integer")

     (and (some? schedule)
          (not (and (map? schedule)
                    (string? (:cron schedule))
                    (or (nil? (:queue schedule))
                        (string? (:queue schedule))))))
     (conj (str ":workflow/schedule must be {:cron string} with an optional "
                ":queue string")))))

(defn validate-workflow!
  "Throws ex-info with the collected errors when `definition` is invalid;
  returns it unchanged when valid."
  [definition]
  (when-let [errors (workflow-definition-errors definition)]
    (throw (ex-info "Invalid workflow definition"
                    {:workflow/key (:workflow/key definition)
                     :workflow/validation-errors errors})))
  definition)

;; -- Scheduled-workflow bridge ------------------------------------------------

(definterface ScheduledWorkflowFn
  ;; The 1.0.0 SchedulerService refuses to fire a schedule unless the
  ;; registered workflow Method has the exact (Instant, Object) parameter
  ;; types (SchedulerService/EXPECTED_PARAMETERS — on mismatch it logs
  ;; "invalid signature" and silently never starts the schedule), so
  ;; scheduled workflows can't be registered via IFn.invoke(Object) like the
  ;; regular ones.
  (call [^java.time.Instant fireTime ^Object context]))

(defn scheduled-workflow-target
  ;; Bridge: the scheduler's [fire-time context] call becomes the workflow fn's
  ;; single {:scheduled/at .. :schedule/context ..} input map.
  [instance wf-fn]
  (reify ScheduledWorkflowFn
    (call [_ fire-time context]
      (wf-fn instance {:scheduled/at fire-time
                       :schedule/context context}))))

;; -- Registration -------------------------------------------------------------

(defn register-workflow!
  "Register a Clojure fn as a named DBOS workflow (before launch). Returns the
  definition with :workflow/registered attached."
  [^DBOS instance {wf-key :workflow/key
                   wf-fn :workflow/fn
                   schedule :workflow/schedule
                   max-recovery-attempts :workflow/max-recovery-attempts
                   :as workflow}]
  (validate-workflow! workflow)
  (let [{:keys [wf-name class-name]} (workflow-identity wf-key)
        target (if schedule
                 (scheduled-workflow-target instance wf-fn)
                 (fn [input] (wf-fn instance input)))
        invoke-method (if schedule
                        (.getMethod ScheduledWorkflowFn "call"
                                    (into-array Class [Instant Object]))
                        (.getMethod clojure.lang.IFn "invoke"
                                    (into-array Class [Object])))
        registered (.registerWorkflow (.integration instance)
                                      wf-name
                                      class-name
                                      nil
                                      target
                                      invoke-method
                                      (some-> max-recovery-attempts int)
                                      nil)]
    (assoc workflow :workflow/registered registered)))

(defn register-workflows!
  "Register all definitions (before launch), returning a
  :workflow/key -> definition registry."
  [^DBOS instance workflows]
  (into {}
        (map (juxt :workflow/key (partial register-workflow! instance)))
        workflows))

;; -- Lifecycle ----------------------------------------------------------------

(defn create
  "Construct the DBOS instance, register queues and workflows. Does NOT
  launch — the caller controls when the executor goes live via `launch!`.

  - :config    a map for `dbos-config` (see its docstring)
  - :queues    a seq of `dev.dbos.transact.workflow.Queue` to register
  - :workflows a seq of workflow definition maps to register

  Returns the raw DBOS instance — pass it directly to `launch!`,
  `start-workflow!`, `apply-schedules!` and `shutdown!`."
  ^DBOS
  [{:keys [config queues workflows]}]
  (let [instance (DBOS. (dbos-config config))]
    (doseq [^Queue q queues] (.registerQueue instance q))
    (register-workflows! instance workflows)
    instance))

(defn launch!
  "Launch the DBOS executor. Call after workflows are registered on the instance."
  [^DBOS dbos]
  (.launch dbos))

(defn shutdown!
  "Shut down the DBOS executor, draining in-flight workflows."
  [^DBOS dbos]
  (.shutdown dbos))

(defn start-workflow!
  "Start a registered workflow, returning a deref-able WorkflowHandle
  (@handle blocks for the result).

  Called from INSIDE another workflow's body it starts a child (parent linkage
  is recorded by DBOS via ambient context); do so on the workflow thread in
  deterministic order (mapv, never pmap/future) — replay depends on it.

  - `dbos`       the DBOS instance returned by `create`
  - `wf-key`     keyword the workflow was registered under
  - `id-or-opts` a workflow-id string, an options map (see `->workflow-opts`),
                 or a pre-built StartWorkflowOptions — pass a stable id for
                 idempotent starts. Omitting the id (pass `nil` or `{}`)
                 autogenerates a random UUID: no idempotent de-dup, but the id
                 is still readable via `(workflow-id)` in the body or off the
                 handle.
  - `input`      the single serializable workflow argument

  The workflow id is available inside the body via `(workflow-id)` and on the
  returned handle — it is NOT injected into `input`."
  ^WorkflowHandle
  [^DBOS dbos wf-key id-or-opts input]
  (let [^DBOSIntegration integration (.integration dbos)
        {:keys [wf-name class-name]} (workflow-identity wf-key)
        registered (-> (.getRegisteredWorkflow integration wf-name class-name)
                       (.orElse nil))]
    (when-not registered
      (throw (ex-info "Workflow not registered"
                      {:workflow/key wf-key})))

    (let [normalized (->workflow-opts id-or-opts)
          built (::built normalized)
          start-opts (cond
                       (instance? StartWorkflowOptions built) built

                       built
                       (throw (ex-info "start-workflow! takes StartWorkflowOptions, not enqueue options - use enqueue-workflow! or an options map"
                                       {:error/type ::invalid-options
                                        :workflow/key wf-key
                                        :options built}))

                       :else
                       (->start-options
                        (update normalized :app-version
                                #(resolve-app-version dbos %))))]
      (add-derefable
       (.startRegisteredWorkflow integration
                                 registered
                                 (object-array [input])
                                 start-opts)))))

(defn enqueue-workflow!
  "Enqueue a workflow BY NAME on a queue, returning a deref-able WorkflowHandle
  (@handle blocks for the result).

  Unlike `start-workflow!` it needs no reference to the workflow fn, and the
  workflow need NOT be registered on this instance: it can target a workflow
  registered by another process or another application sharing the system
  database, or one written with another DBOS SDK (Python/TS/Go).

  Works on both a DBOS instance (an executor) and a DBOSClient (a process that
  runs no executor, e.g. a web tier) — `dbos.client/enqueue-workflow!` is the
  same function.

  Called from INSIDE another workflow's body (DBOS instance) it behaves like
  `start-workflow!`: the enqueue is recorded as a step of the parent, and the
  child (absent an explicit id) gets an id derived from the parent's, so
  replaying the parent returns the recorded child instead of enqueuing it
  twice. Do so on the workflow thread in deterministic order (mapv, never
  pmap/future) — replay depends on it.

  - `dbos-or-client` the DBOS instance returned by `create`, or a DBOSClient
                 (see `dbos.client/create-client`)
  - `wf-target`  a namespaced keyword (the workflow's registration key, giving
                 its workflowName + className), or a non-blank String workflow
                 name with no className — for workflows registered by
                 other-language SDKs, which look workflows up by name alone.
                 NOTE: a Java executor in DBOS 1.1 can't run a workflow
                 enqueued without a className (NPE on dequeue; fixed in 1.2 as
                 DBOSWorkflowFunctionNotFoundException), so the String form is
                 for non-Java targets only
  - `id-or-opts` a workflow-id string, an options map (see `->workflow-opts`),
                 or a pre-built EnqueueOptions (forwarded verbatim). A queue is
                 REQUIRED for the string/map forms — set :workflow/queue (a
                 name string, Queue or QueueName instance); without one it
                 throws ex-info with :error/type :dbos.core/missing-queue
                 (:dbos.client/missing-queue for a DBOSClient). A
                 StartWorkflowOptions is rejected with ex-info
                 :dbos.core/invalid-options, and so is a legacy
                 DBOSClient$EnqueueOptions on a DBOS instance (a DBOSClient
                 still accepts it, but the class is deprecated in DBOS)
  - `input`      the single serializable workflow argument

  (enqueue-workflow! dbos-or-client :my/wf
                     {:workflow/id \"wf-1\" :workflow/queue \"my-queue\"}
                     {:some \"input\"})"
  ^WorkflowHandle
  [dbos-or-client wf-target id-or-opts input]
  (let [opts (resolve-enqueue-options dbos-or-client wf-target id-or-opts)]
    (add-derefable
     (-enqueue-workflow! dbos-or-client opts (object-array [input])))))

(defn apply-schedules!
  "Install a WorkflowSchedule for every definition carrying a :workflow/schedule.
  Call AFTER launch; no-op when none are scheduled. With a queue (:queue in the
  schedule) run it only on executor(s) listening on that queue; without one the
  schedule fires on the registering executor."
  [^DBOS dbos definitions]
  (let [->schedule (fn [{wf-key :workflow/key
                         {:keys [cron queue]} :workflow/schedule}]
                     (let [{:keys [wf-name class-name]} (workflow-identity wf-key)
                           schedule (WorkflowSchedule. wf-name wf-name class-name cron)]
                       (cond-> schedule
                         queue (.withQueueName queue))))
        schedules (into []
                        (comp (filter :workflow/schedule)
                              (map ->schedule))
                        definitions)]
    (when (seq schedules)
      (.applySchedules dbos ^java.util.List schedules))))
