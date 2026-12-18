(ns dbos.query
  "Read-side of DBOS (list/status/steps), over both a DBOS instance and a
  DBOSClient via a protocol. Clojure maps in, Clojure maps out."
  (:import
   (dev.dbos.transact DBOS DBOSClient)
   (dev.dbos.transact.workflow ErrorResult
                               ListWorkflowsInput
                               StepInfo
                               WorkflowState
                               WorkflowStatus)))

(defn- ->coll
  "Normalise a list-style filter value: nil -> [], a collection -> a vector of
  it, anything else (e.g. a single string) -> a one-element vector."
  [x]
  (cond
    (nil? x) []
    (coll? x) (vec x)
    :else [x]))

(defn ->list-workflows-input
  "Build a ListWorkflowsInput from a map. Supported keys.

  List-style filters (:workflow-ids, :statuses, :executor-ids,
  :application-names, :schedule-names) each take ONE value or a collection of
  them; a single string is the same as a one-element vector.

   - :workflow-ids       - Workflow UUID(s) to query
   - :workflow-name      - Filter by workflow function name
   - :statuses           - Status string(s) (PENDING, ERROR, etc.)
   - :status             - DEPRECATED alias of :statuses, still honoured and
                           merged into it; use :statuses
   - :queue-name         - Filter by queue name
   - :executor-ids       - Executor ID(s)
   - :start-time         - OffsetDateTime for created_at >= filter
   - :end-time           - OffsetDateTime for created_at <= filter
   - :limit              - Max results to return
   - :offset             - Pagination offset
   - :sort-desc?         - Sort by creation time descending
   - :load-input?        - Include workflow inputs in result
   - :load-output?       - Include workflow outputs in result
   - :workflow-id-prefix - Filter by workflow-id prefix
   - :application-names  - DBOS application name(s)
   - :schedule-names     - Schedule name(s) (scheduled workflows)"
  ^ListWorkflowsInput
  [m]
  (let [states (mapv #(WorkflowState/valueOf %)
                     (concat (->coll (:statuses m)) (->coll (:status m))))
        application-names (->coll (:application-names m))
        schedule-names (->coll (:schedule-names m))]
    (cond-> (ListWorkflowsInput.)
      (:workflow-ids m) (.withWorkflowIds ^java.util.List (->coll (:workflow-ids m)))
      (:workflow-name m) (.withWorkflowName ^String (:workflow-name m))
      (seq states) (.withStatus ^java.util.List states)
      (:queue-name m) (.withQueueName ^String (:queue-name m))
      (:executor-ids m) (.withExecutorIds ^java.util.List (->coll (:executor-ids m)))
      (:start-time m) (.withStartTime (:start-time m))
      (:end-time m) (.withEndTime (:end-time m))
      (:limit m) (.withLimit (int (:limit m)))
      (:offset m) (.withOffset (int (:offset m)))
      (some? (:sort-desc? m)) (.withSortDesc (:sort-desc? m))
      (some? (:load-input? m)) (.withLoadInput (:load-input? m))
      (some? (:load-output? m)) (.withLoadOutput (:load-output? m))
      (:workflow-id-prefix m) (.withWorkflowIdPrefix ^String (:workflow-id-prefix m))
      (seq application-names) (.withApplicationName ^java.util.List application-names)
      (seq schedule-names) (.withScheduleName ^java.util.List schedule-names))))

(defn- get-error-message
  [err]
  (when err
    (if (instance? ErrorResult err)
      (.message ^ErrorResult err)
      (str err))))

(defn workflow-status->map
  "Convert a WorkflowStatus record to a Clojure map. :application-name is the
  DBOS application that ran it; :schedule-name is nil unless a schedule
  started it."
  [^WorkflowStatus ws]
  (when ws
    {:workflow-id (.workflowId ws)
     :parent-workflow-id (.parentWorkflowId ws)
     :status (str (.status ws))
     :workflow-name (.workflowName ws)
     :class-name (.className ws)
     :executor-id (.executorId ws)
     :created-at (.createdAt ws)
     :updated-at (.updatedAt ws)
     :app-version (.appVersion ws)
     :recovery-attempts (.recoveryAttempts ws)
     :queue-name (.queueName ws)
     :timeout-ms (.timeoutMs ws)
     :deadline-epoch-ms (.deadlineEpochMs ws)
     :started-at-epoch-ms (.startedAtEpochMs ws)
     :priority (.priority ws)
     :application-name (.applicationName ws)
     :schedule-name (.scheduleName ws)
     :input (some-> (.input ws) vec)
     :output (.output ws)
     :error (get-error-message (.error ws))}))

(defn step-info->map
  "Convert a StepInfo record to a Clojure map, or nil for nil."
  [^StepInfo si]
  (when si
    {:function-id (.functionId si)
     :function-name (.functionName si)
     :output (.output si)
     :error (get-error-message (.error si))
     :child-workflow-id (.childWorkflowId si)
     :started-at (.startedAt si)
     :completed-at (.completedAt si)
     :started-at-epoch-ms (.startedAtEpochMs si)
     :completed-at-epoch-ms (.completedAtEpochMs si)
     :serialization (.serialization si)
     :application-name (.applicationName si)}))

(defprotocol WorkflowQueryable
  "Read-side of DBOS, satisfied by both a DBOS instance and a DBOSClient."
  (-list-workflows [this input])
  (-get-workflow-status [this workflow-id])
  (-list-workflow-steps [this workflow-id]))

(extend-protocol WorkflowQueryable
  DBOS
  (-list-workflows [this input] (.listWorkflows ^DBOS this input))
  (-get-workflow-status [this workflow-id] (.getWorkflowStatus ^DBOS this workflow-id))
  (-list-workflow-steps [this workflow-id]
    (.listWorkflowSteps ^DBOS this ^String workflow-id))

  DBOSClient
  (-list-workflows [this input] (.listWorkflows ^DBOSClient this input))
  (-get-workflow-status [this workflow-id] (.getWorkflowStatus ^DBOSClient this workflow-id))
  (-list-workflow-steps [this workflow-id]
    (.listWorkflowSteps ^DBOSClient this ^String workflow-id)))

(defn list-workflows
  "Query workflows from DBOS with optional filters, returning a vector of
  status maps. `queryable` is either a DBOS instance or a DBOSClient — the
  same call works on both. See `->list-workflows-input` for the filter keys;
  each list-style filter takes one value or a collection.

   Example:
   (list-workflows client
                   {:workflow-ids [\"hello-123\" \"hello-345\"]
                    :workflow-name \"bulk-create-opening-child-workflow\"
                    :statuses [\"PENDING\" \"ERROR\"]})"
  [queryable query-params]
  (->> (->list-workflows-input query-params)
       (-list-workflows queryable)
       (mapv workflow-status->map)))

(defn get-workflow-status
  "Get the status map of a single workflow by its ID, or nil if not found.
  `queryable` is either a DBOS instance or a DBOSClient."
  [queryable workflow-id]
  (some-> ^java.util.Optional (-get-workflow-status queryable workflow-id)
          (.orElse nil)
          workflow-status->map))

(defn list-workflow-steps
  "List the recorded steps of a workflow (by id) as a vector of maps, in
  execution order. `queryable` is either a DBOS instance or a DBOSClient.

  Each step map has :function-id, :function-name, :output, :error,
  :child-workflow-id, :started-at, :completed-at, :started-at-epoch-ms,
  :completed-at-epoch-ms, :serialization, and :application-name."
  [queryable workflow-id]
  (mapv step-info->map (-list-workflow-steps queryable workflow-id)))

(defn- expand-tree
  [queryable workflow-id {:keys [max-depth] :as opts} depth path]
  (when-let [status (get-workflow-status queryable workflow-id)]
    (let [expand? (fn [expanded child-id]
                    (and child-id
                         (< depth max-depth)
                         ;; a child is referenced twice — once where it was
                         ;; started, again by the DBOS.getResult step that
                         ;; awaited it. Expand the first mention only.
                         (not (contains? expanded child-id))
                         ;; guard against a malformed parent/child cycle
                         (not (contains? path child-id))))
          [steps _]
          (reduce (fn [[acc expanded] {:keys [child-workflow-id] :as step}]
                    (if (expand? expanded child-workflow-id)
                      [(conj acc (assoc step :child-workflow
                                        (expand-tree queryable child-workflow-id opts
                                                     (inc depth)
                                                     (conj path child-workflow-id))))
                       (conj expanded child-workflow-id)]
                      [(conj acc step) expanded]))
                  [[] #{}]
                  (list-workflow-steps queryable workflow-id))]
      (assoc status :steps steps))))

(defn workflow-tree
  "A workflow with its steps, and every child workflow expanded in place — the
  whole durable execution as one data structure, for debugging at the REPL.
  Returns nil when the workflow doesn't exist.

  The result is a `get-workflow-status` map plus `:steps`. Each step keeps its
  `:child-workflow-id` and, when it started one, gains `:child-workflow` with
  that child's own tree — recursively, so grandchildren are expanded too.

  Awaiting a child records a second `DBOS.getResult` step pointing at the same
  child, so each child is expanded once (at the step that started it); the
  awaiting step keeps just the `:child-workflow-id`.

  Inputs and outputs come back as real Clojure data: DBOS deserializes them
  with the serializer the instance/client was built with.

  Options:
  - `:max-depth` how deep to expand (default 10). Steps deeper than this keep
    `:child-workflow-id` but are not expanded.

  This is one query per workflow in the tree, so it's a debugging tool — not
  something to call on a hot path.

    (clojure.pprint/pprint (workflow-tree dbos \"sync-user-john\"))"
  ([queryable workflow-id]
   (workflow-tree queryable workflow-id nil))
  ([queryable workflow-id opts]
   (expand-tree queryable workflow-id (merge {:max-depth 10} opts) 0 #{workflow-id})))
