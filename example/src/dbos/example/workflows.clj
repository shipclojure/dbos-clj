(ns dbos.example.workflows
  "Example workflows wired as Integrant components. A workflow fn is
  `[deps dbos input]`, partially applied to `deps` at registration so DBOS
  sees the `[dbos input]` shape it expects."
  (:require
   [dbos.core :as dbos :refer [run-step]]
   [integrant.core :as ig]
   [taoensso.telemere :as t])
  (:import
   (java.time Duration Instant)))

(defn dummy-workflow
  "Echo `input` back enriched with durable step values: a stamp, a bare
  progress log, and a short durable sleep."
  [{:keys [greeting]} dbos input]
  (let [stamped (run-step dbos "stamp-input"
                          (assoc input
                                 :workflow/stamped-at (Instant/now)
                                 :workflow/stamp-id (random-uuid)))]
    ;; Logging is not a step — bare, between steps, so it fires on every run.
    (t/log! {:id :example.dummy/progress
             :data {:input input}}
            (str greeting ", " (:message input)))
    (dbos/workflow-sleep dbos (Duration/ofMillis 50))
    (run-step dbos "summarize"
              (assoc stamped :workflow/status :completed))))

(defn dummy-parent-workflow
  "Start a single `dummy-workflow` child and wait for it."
  [_deps dbos input]
  (let [handle (dbos/start-workflow!
                dbos :dbos.example/dummy
                {:workflow/id (str (dbos/workflow-id) "|child")}
                input)]
    {:workflow/status :completed
     :child/workflow-id (.workflowId handle)
     :child/result @handle}))

(defn enqueue-parent-workflow
  "Enqueue a `dummy-workflow` child BY NAME on the queue and wait for it. No
  child id is passed: DBOS derives one from the parent's and records the
  enqueue as a parent step, so a replay won't enqueue it twice."
  [{:keys [queue]} dbos input]
  (let [handle (dbos/enqueue-workflow! dbos :dbos.example/dummy
                                       {:workflow/queue queue}
                                       input)]
    {:workflow/status :completed
     :child/workflow-id (.workflowId handle)
     :child/result @handle}))

(defn process-item-workflow
  "One unit of the fan-out: durably process a single `:item`."
  [_deps dbos {:keys [item]}]
  (let [result (run-step dbos "process-item"
                         ;; stand-in for real async work (HTTP/DB/compute)
                         {:item item :squared (* item item)})]
    (dbos/workflow-sleep dbos (Duration/ofMillis 25)) ; simulate latency
    (assoc result :processed? true)))

(defn fan-out-workflow
  "Scatter/gather: fan out one `process-item` child per item, await all, then
  aggregate. Children are started up front (sequential `mapv`, never
  pmap/future) so they run concurrently on the queue before we deref any."
  [{:keys [queue]} dbos {:keys [n] :or {n 5}}]
  (let [items   (run-step dbos "gather-input" (vec (range 1 (inc n))))
        parent  (dbos/workflow-id)
        handles (mapv (fn [item]
                        (dbos/start-workflow!
                         dbos :dbos.example/process-item
                         {:workflow/id (str parent "|item-" item)
                          :workflow/queue queue}
                         {:item item}))
                      items)
        results (mapv deref handles)]
    (run-step dbos "aggregate"
              {:workflow/status :completed
               :n (count results)
               :sum-of-squares (reduce + (map :squared results))
               :items results})))

(defn heartbeat-workflow
  "A scheduled workflow: DBOS invokes it each cron tick with
  {:scheduled/at <Instant> :schedule/context <ctx>} as input."
  [_deps dbos {:scheduled/keys [at]}]
  (run-step dbos "record-heartbeat"
            {:workflow/status :completed
             :heartbeat/at (or at (Instant/now))}))

;; -- Integrant workflow components -------------------------------------------

(derive :dbos.example.workflow/dummy :dbos/workflow)
(derive :dbos.example.workflow/dummy-parent :dbos/workflow)
(derive :dbos.example.workflow/enqueue-parent :dbos/workflow)
(derive :dbos.example.workflow/process-item :dbos/workflow)
(derive :dbos.example.workflow/fan-out :dbos/workflow)
(derive :dbos.example.workflow/heartbeat :dbos/workflow)

(defmethod ig/init-key :dbos.example.workflow/dummy
  [_ deps]
  {:workflow/key :dbos.example/dummy
   :workflow/fn (partial dummy-workflow deps)})

(defmethod ig/init-key :dbos.example.workflow/dummy-parent
  [_ deps]
  {:workflow/key :dbos.example/dummy-parent
   :workflow/fn (partial dummy-parent-workflow deps)})

(defmethod ig/init-key :dbos.example.workflow/enqueue-parent [_ deps]
  {:workflow/key :dbos.example/enqueue-parent
   :workflow/fn (partial enqueue-parent-workflow deps)})

(defmethod ig/init-key :dbos.example.workflow/process-item [_ deps]
  {:workflow/key :dbos.example/process-item
   :workflow/fn (partial process-item-workflow deps)})

(defmethod ig/init-key :dbos.example.workflow/fan-out [_ deps]
  {:workflow/key :dbos.example/fan-out
   :workflow/fn (partial fan-out-workflow deps)})

(defmethod ig/init-key :dbos.example.workflow/heartbeat [_ deps]
  {:workflow/key :dbos.example/heartbeat
   :workflow/fn (partial heartbeat-workflow deps)
   :workflow/schedule {:cron "*/2 * * * * *"}}) ; every 2s (SPRING53 6-field)
