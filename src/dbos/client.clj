(ns dbos.client
  "Out-of-process workflow enqueuing via `DBOSClient`. Stateless — the consumer
  owns the client's lifecycle (`.close` on shutdown)."
  (:require
   [clojure.string :as str]
   [dbos.core :as core]
   [dbos.serializer :as serializer])
  (:import
   (dev.dbos.transact DBOSClient DBOSClient$EnqueueOptions EnqueueOptions)
   (dev.dbos.transact.json DBOSSerializer)
   (dev.dbos.transact.workflow WorkflowHandle)
   (javax.sql DataSource)))

(defn create-client
  "Build a DBOSClient wired with the transit serializer. Caller owns lifecycle
  (`.close` on shutdown).

  - :datasource         any `javax.sql.DataSource` (e.g. a HikariCP pool), OR
  - :database-url + :db-user + :db-password
  - :schema             optional DBOS schema for the system tables
  - :serializer         optional DBOSSerializer (defaults to the transit
                        serializer)
  - :application-name   optional String; scopes the client to that
                        application's rows when several apps share one system
                        database. Without it (nil or blank) the client sees
                        every application's rows
  - :use-listen-notify? optional boolean; use Postgres LISTEN/NOTIFY for
                        result/event wakeups instead of polling. Defaults to
                        false in DBOS 1.1. When no listen flag is given,
                        :database-url with :application-name passes false
                        explicitly (no DBOS ctor takes an application name
                        without it) and every other combination relies on the
                        DBOS constructor default, also false, so behaviour is
                        identical

  The connection is opened eagerly: DBOS reads the system schema version on
  construction and throws when the database is unreachable."
  ^DBOSClient
  [{:keys [datasource database-url db-user db-password schema serializer
           application-name use-listen-notify?]}]
  (let [^DBOSSerializer serializer (or serializer (serializer/transit-serializer))
        ;; blank names count as absent, like the other optional strings
        ^String app-name (when-not (str/blank? application-name) application-name)
        listen? (boolean use-listen-notify?)]
    (cond
      (and datasource app-name (some? use-listen-notify?))
      (DBOSClient. ^DataSource datasource ^String schema serializer listen? app-name)

      (and datasource app-name)
      (DBOSClient. ^DataSource datasource ^String schema serializer app-name)

      (and datasource (some? use-listen-notify?))
      (DBOSClient. ^DataSource datasource ^String schema serializer listen?)

      datasource
      (DBOSClient. ^DataSource datasource ^String schema serializer)

      (and database-url app-name)
      (DBOSClient. ^String database-url ^String db-user ^String db-password
                   ^String schema serializer listen? app-name)

      (and database-url (some? use-listen-notify?))
      (DBOSClient. ^String database-url ^String db-user ^String db-password
                   ^String schema serializer listen?)

      database-url
      (DBOSClient. ^String database-url ^String db-user ^String db-password
                   ^String schema serializer)

      :else
      (throw (ex-info "create-client needs :datasource or :database-url"
                      {:error/type :dbos.client/missing-datasource})))))

(defn enqueue-workflow!
  "Enqueue a workflow for async execution by a DBOS worker on the target queue
  (fire-and-forget). No client-side registry — a typo'd `wf-target` surfaces
  as a durable NOT_FOUND at the worker. Returns a deref-able WorkflowHandle.
  Options are built exactly like `dbos.core/enqueue-workflow!` (see
  `dbos.core/resolve-enqueue-options`).

  - `client`        a DBOSClient instance  (ex. created with `create-client`)
  - `wf-target`     keyword the workflow is registered under, or a non-blank
                    String workflow name with no className — for workflows
                    registered by other-language SDKs, which look workflows up
                    by name alone (a Java executor in DBOS 1.1 can't run those;
                    see `dbos.core/enqueue-workflow!`)
  - `id-or-opts`    a workflow-id string, an options map (see
                    `dbos.core/->workflow-opts`), or a pre-built
                    EnqueueOptions (preferred; a legacy
                    DBOSClient$EnqueueOptions is still accepted but deprecated
                    in DBOS). A queue is REQUIRED for the string/map forms —
                    set :workflow/queue (a name string, Queue or QueueName
                    instance); a pre-built options object encodes its own
                    queue, so the check is skipped for it. A
                    StartWorkflowOptions can't be enqueued and throws ex-info
  - `workflow-data` the single serializable workflow argument

  The workflow id is available inside the body via `(dbos.core/workflow-id)`
  and on the returned handle — it is NOT injected into `workflow-data`.

  (enqueue-workflow! client :my/wf
                     {:workflow/id \"wf-1\" :workflow/queue \"my-queue\"}
                     {:some \"input\"})

  Returns a deref-able `WorkflowHandle`: `@handle` blocks for the result."
  ^WorkflowHandle
  [^DBOSClient client wf-target id-or-opts workflow-data]
  (let [opts (core/resolve-enqueue-options client wf-target id-or-opts
                                           :dbos.client/missing-queue)
        args (object-array [workflow-data])]
    (core/add-derefable
     (if (instance? DBOSClient$EnqueueOptions opts)
       ;; Legacy (deprecated) overload, kept for pre-built legacy options.
       (.enqueueWorkflow client ^DBOSClient$EnqueueOptions opts args)
       (.enqueueWorkflow client ^EnqueueOptions opts args)))))

(defn retrieve-workflow
  "Deref-able handle to an existing workflow by `workflow-id`, via the client."
  ^WorkflowHandle
  [^DBOSClient client workflow-id]
  (core/add-derefable (.retrieveWorkflow client ^String workflow-id)))
