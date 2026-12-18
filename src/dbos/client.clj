(ns dbos.client
  "Out-of-process workflow enqueuing via `DBOSClient`. Stateless — the consumer
  owns the client's lifecycle (`.close` on shutdown)."
  (:require
   [clojure.string :as str]
   [dbos.core :as core]
   [dbos.serializer :as serializer])
  (:import
   (dev.dbos.transact DBOSClient)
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
                        false in DBOS 1.1

  The connection is opened eagerly: DBOS reads the system schema version on
  construction and throws when the database is unreachable."
  ^DBOSClient
  [{:keys [datasource database-url db-user db-password schema serializer
           application-name use-listen-notify?]}]
  ;; DBOS 1.1.1 has no builder or config object for DBOSClient, only
  ;; constructors. Each of the shorter ones delegates to the full one with the
  ;; defaults (listen false, application name null), so we always call the full
  ;; constructor of the chosen source: 2 calls instead of one per combination.
  (let [^DBOSSerializer serializer (or serializer (serializer/transit-serializer))
        ^String schema schema
        ;; blank names count as absent, like the other optional strings
        ^String app-name (when-not (str/blank? application-name) application-name)
        listen? (boolean use-listen-notify?)]
    (cond
      datasource
      (DBOSClient. ^DataSource datasource schema serializer listen? app-name)

      database-url
      (DBOSClient. ^String database-url ^String db-user ^String db-password
                   schema serializer listen? app-name)

      :else
      (throw (ex-info "create-client needs :datasource or :database-url"
                      {:error/type :dbos.client/missing-datasource})))))

(defn enqueue-workflow!
  "Enqueue a workflow for async execution by a DBOS worker on the target queue
  (fire-and-forget), returning a deref-able WorkflowHandle. A thin delegate
  to `dbos.core/enqueue-workflow!`, which accepts a DBOSClient as well as a
  DBOS instance; see it for `wf-target`, `id-or-opts` and the options map. No
  client-side registry — a typo'd `wf-target` surfaces as a durable NOT_FOUND
  at the worker.

  - `client`        a DBOSClient instance (ex. created with `create-client`)
  - `workflow-data` the single serializable workflow argument

  A queue is REQUIRED for the string/map forms: without one it throws ex-info
  with :error/type :dbos.client/missing-queue. A pre-built legacy
  DBOSClient$EnqueueOptions is still accepted but deprecated in DBOS (a
  warning is logged once).

  (enqueue-workflow! client :my/wf
                     {:workflow/id \"wf-1\" :workflow/queue \"my-queue\"}
                     {:some \"input\"})

  Returns a deref-able `WorkflowHandle`: `@handle` blocks for the result."
  ^WorkflowHandle
  [^DBOSClient client wf-target id-or-opts workflow-data]
  (core/enqueue-workflow! client wf-target id-or-opts workflow-data))

(defn retrieve-workflow
  "Deref-able handle to an existing workflow by `workflow-id`, via the client."
  ^WorkflowHandle
  [^DBOSClient client workflow-id]
  (core/add-derefable (.retrieveWorkflow client ^String workflow-id)))
