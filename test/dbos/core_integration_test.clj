(ns dbos.core-integration-test
  "Live-DBOS tests. Boot the minimalistic Integrant example
  (`dbos.example.system`, under example/) against a throwaway Postgres and
  exercise the dummy + dummy-parent workflows end-to-end through the executor
  and the transit serializer — the library used exactly as a real consumer
  wires it, rather than ad-hoc setup.

  Proves the durable-execution guarantees (completion, same-id replay,
  implicit parent/child linkage) and the consumer-facing surfaces (Integrant
  lifecycle, client enqueue/query) rather than any domain logic.

  The system fixture lives in `dbos.test-system`, which documents the env vars
  and the Postgres it needs."
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [dbos.client :as client]
   [dbos.core :as core]
   [dbos.query :as query]
   [dbos.test-system :as test-system :refer [*client* *instance*]])
  (:import
   (dev.dbos.transact DBOS DBOSClient$EnqueueOptions EnqueueOptions)
   (dev.dbos.transact.workflow ForkOptions QueueName WorkflowHandle)
   (java.time Duration)))

(def ^:private example-queue-name test-system/queue-name)

(use-fixtures :once test-system/with-example-system)

(defn- start-dummy! ^WorkflowHandle [wf-id input]
  (core/start-workflow! *instance* :dbos.example/dummy wf-id input))

;; ^WorkflowHandle: a return hint doesn't propagate through a wrapper fn, so
;; these need their own even though `start-workflow!` carries one.
(defn- start-parent! ^WorkflowHandle [wf-id input]
  (core/start-workflow! *instance* :dbos.example/dummy-parent wf-id input))

(deftest ^:integration dummy-workflow-test
  (let [wf-id (str "test-dummy-" (random-uuid))
        handle (start-dummy! wf-id {:message "from-test"})
        result @handle]
    (testing "completes and returns the enriched input"
      (is (= "from-test" (:message result)))
      (is (= :completed (:workflow/status result)))
      (is (uuid? (:workflow/stamp-id result)))
      (is (inst? (:workflow/stamped-at result))))

    (testing "the injected java.time handler round-trips a real Instant"
      (is (instance? java.time.Instant (:workflow/stamped-at result))))

    (testing "the handle carries the requested workflow id"
      (is (= wf-id (.workflowId handle))))

    (testing "re-starting the same workflow-id replays the recorded run"
      (let [result-2 @(start-dummy! wf-id {:message "from-test"})]
        (is (= result result-2))
        (is (= (:workflow/stamp-id result) (:workflow/stamp-id result-2)))))

    (testing "a different workflow-id is a fresh execution"
      (let [result-3 @(start-dummy! (str "test-dummy-" (random-uuid))
                                    {:message "from-test"})]
        (is (not= (:workflow/stamp-id result) (:workflow/stamp-id result-3)))))))

(deftest ^:integration child-workflow-test
  (let [wf-id (str "test-parent-" (random-uuid))
        handle (start-parent! wf-id {:message "from-parent"})
        result @handle]
    (testing "parent starts a child and derefs its result inline"
      (is (= :completed (:workflow/status result)))
      (is (= (str wf-id "|child") (:child/workflow-id result)))
      (is (= "from-parent" (get-in result [:child/result :message])))
      (is (= :completed (get-in result [:child/result :workflow/status]))))

    (testing "replaying the parent returns the recorded child, no duplicate"
      (let [result-2 @(start-parent! wf-id {:message "from-parent"})]
        (is (= result result-2))))))

(deftest ^:integration start-workflow-validation-test
  (testing "starting an unregistered workflow name throws synchronously"
    (is (thrown-with-msg? clojure.lang.ExceptionInfo #"Workflow not registered"
                          (core/start-workflow! *instance* :dbos.example/nope {} {})))))

(deftest ^:integration client-enqueue-and-query-test
  (let [wf-id (str "test-enqueue-" (random-uuid))
        handle (client/enqueue-workflow! *client* :dbos.example/dummy
                                         {:workflow/id wf-id
                                          :workflow/queue example-queue-name}
                                         {:message "enqueued"})
        result @handle]
    (testing "the enqueued workflow runs on the in-process executor"
      (is (= "enqueued" (:message result)))
      (is (= :completed (:workflow/status result)))
      ;; the workflow id is NOT injected into the input — it rides on the
      ;; handle instead
      (is (= wf-id (.workflowId handle))))

    (testing "get-workflow-status works via the client"
      (is (= "SUCCESS" (:status (query/get-workflow-status *client* wf-id)))))

    (testing "get-workflow-status works via the in-process instance too"
      (is (= "SUCCESS" (:status (query/get-workflow-status *instance* wf-id)))))

    (testing "list-workflows finds the workflow by id prefix"
      (let [rows (query/list-workflows *client* {:workflow-id-prefix wf-id})]
        (is (= 1 (count rows)))
        (is (= wf-id (:workflow-id (first rows))))
        (is (= "SUCCESS" (:status (first rows))))))))

(deftest ^:integration client-enqueue-timeout-test
  (testing "a :workflow/timeout Duration on the map form enqueues and completes"
    (let [wf-id (str "test-enqueue-timeout-" (random-uuid))
          handle (client/enqueue-workflow! *client* :dbos.example/dummy
                                           {:workflow/id wf-id
                                            :workflow/queue example-queue-name
                                            :workflow/timeout (Duration/ofMinutes 1)}
                                           {:message "timed"})]
      (is (= "timed" (:message @handle)))
      (is (= wf-id (.workflowId handle))))))

(deftest ^:integration client-enqueue-prebuilt-options-test
  (let [{:keys [wf-name class-name]} (core/workflow-identity :dbos.example/dummy)]
    (testing "a pre-built EnqueueOptions enqueues and completes"
      (let [wf-id (str "test-enqueue-built-" (random-uuid))
            built (.withWorkflowId (EnqueueOptions. ^String wf-name ^String class-name
                                                    (QueueName. example-queue-name))
                                   wf-id)
            handle (client/enqueue-workflow! *client* :dbos.example/dummy built
                                             {:message "built"})]
        (is (= "built" (:message @handle)))
        (is (= wf-id (.workflowId handle)))))

    (testing "a pre-built legacy DBOSClient$EnqueueOptions still enqueues and completes"
      (let [wf-id (str "test-enqueue-legacy-" (random-uuid))
            built (.withWorkflowId (DBOSClient$EnqueueOptions. ^String wf-name ^String class-name
                                                               ^String example-queue-name)
                                   wf-id)
            handle (client/enqueue-workflow! *client* :dbos.example/dummy built
                                             {:message "legacy"})]
        (is (= "legacy" (:message @handle)))
        (is (= wf-id (.workflowId handle)))))))

(deftest ^:integration core-enqueue-workflow-accepts-client-test
  (testing "dbos.core/enqueue-workflow! takes a DBOSClient, same as the instance"
    (let [wf-id (str "test-core-enqueue-client-" (random-uuid))
          handle (core/enqueue-workflow! *client* :dbos.example/dummy
                                         {:workflow/id wf-id
                                          :workflow/queue example-queue-name}
                                         {:message "core-client"})]
      (is (= "core-client" (:message @handle)))
      (is (= wf-id (.workflowId handle)))))

  (testing "a missing queue on an instance keeps :dbos.core/missing-queue"
    (is (= :dbos.core/missing-queue
           (try (core/enqueue-workflow! *instance* :dbos.example/dummy "wf-no-queue" {})
                (catch clojure.lang.ExceptionInfo e (:error/type (ex-data e))))))))

(deftest ^:integration core-enqueue-workflow-test
  (testing "enqueues a workflow by keyword on the instance and completes"
    (let [wf-id (str "test-core-enqueue-" (random-uuid))
          handle (core/enqueue-workflow! *instance* :dbos.example/dummy
                                         {:workflow/id wf-id
                                          :workflow/queue example-queue-name}
                                         {:message "core-enqueued"})]
      (is (= "core-enqueued" (:message @handle)))
      (is (= :completed (:workflow/status @handle)))
      (is (= wf-id (.workflowId handle)))
      (is (= example-queue-name
             (:queue-name (query/get-workflow-status *instance* wf-id)))))))

(deftest ^:integration enqueue-child-workflow-test
  (let [wf-id (str "test-enqueue-parent-" (random-uuid))
        start! #(core/start-workflow! *instance* :dbos.example/enqueue-parent wf-id
                                      {:message "from-enqueue-parent"})
        result @(start!)
        child-id (:child/workflow-id result)]
    (testing "the parent enqueues a child and derefs its result inline"
      (is (= :completed (:workflow/status result)))
      (is (= "from-enqueue-parent" (get-in result [:child/result :message]))))

    (testing "the enqueue is recorded as a parent step carrying the child id"
      (is (some #(= child-id (:child-workflow-id %))
                (query/list-workflow-steps *instance* wf-id))))

    (testing "the child is linked to the parent and ran on the queue"
      (is (= {:parent-workflow-id wf-id :queue-name example-queue-name :status "SUCCESS"}
             (select-keys (query/get-workflow-status *instance* child-id)
                          [:parent-workflow-id :queue-name :status]))))

    ;; NOTE: this only proves same-id idempotency — DBOS returns the already
    ;; completed parent's recorded output without running its body again. It
    ;; does NOT prove the enqueue step itself is replay-safe; see
    ;; `enqueue-child-workflow-replay-test` for that.
    (testing "re-starting the completed parent returns the recorded result, no duplicate"
      (is (= result @(start!)))
      (is (= 1 (count (query/list-workflows *instance*
                                            {:workflow-id-prefix wf-id
                                             :workflow-name "dummy"})))))))

(deftest ^:integration enqueue-child-workflow-replay-test
  ;; Forking a completed parent at a later step re-executes its body from
  ;; there, with the earlier steps' recorded outputs copied over — the same
  ;; replay a crash recovery performs. If the in-workflow `enqueue-workflow!`
  ;; were not recorded as a parent step, the second run would enqueue a second
  ;; child (id `<fork-id>-<function-id>`) and run it again.
  (let [wf-id (str "test-enqueue-replay-" (random-uuid))
        fork-id (str wf-id "-fork")
        result @(core/start-workflow! *instance* :dbos.example/enqueue-parent wf-id
                                      {:message "replay"})
        child-id (:child/workflow-id result)
        enqueue-step (->> (query/list-workflow-steps *instance* wf-id)
                          (filter #(= child-id (:child-workflow-id %)))
                          first)
        dummy-rows #(query/list-workflows *instance*
                                          {:workflow-id-prefix wf-id
                                           :workflow-name "dummy"})]
    (testing "the child id is derived deterministically from the parent id"
      (is (= (str wf-id "-" (:function-id enqueue-step)) child-id)))

    (testing "exactly one child exists before the replay"
      (is (= [child-id] (mapv :workflow-id (dummy-rows)))))

    (let [forked-result @(core/add-derefable
                          (.forkWorkflow ^DBOS *instance* ^String wf-id
                                         (int (inc (:function-id enqueue-step)))
                                         (.withForkedWorkflowId (ForkOptions.) fork-id)))]
      (testing "the forked parent re-ran its body but resolved to the original child"
        (is (= child-id (:child/workflow-id forked-result)))
        (is (= (:child/result result) (:child/result forked-result))
            "same child result (same stamp-id): the child did not run again")
        (is (= "SUCCESS" (:status (query/get-workflow-status *instance* fork-id)))))

      (testing "still exactly one child row — no second enqueue"
        (is (= [child-id] (mapv :workflow-id (dummy-rows))))))))

(deftest ^:integration fan-out-workflow-test
  (let [wf-id (str "test-fanout-" (random-uuid))
        result @(core/start-workflow! *instance* :dbos.example/fan-out wf-id {:n 5})]
    (testing "gathers input, fans out 5 children, aggregates their results"
      (is (= :completed (:workflow/status result)))
      (is (= 5 (:n result)))
      ;; 1^2 + 2^2 + 3^2 + 4^2 + 5^2 = 55
      (is (= 55 (:sum-of-squares result)))
      (is (= 5 (count (:items result))))
      (is (every? :processed? (:items result))))
    (testing "each child ran under a stable per-item id derived from the parent"
      (let [child-id (str wf-id "|item-3")
            status (query/get-workflow-status *instance* child-id)]
        (is (= "SUCCESS" (:status status)))))
    (testing "replaying the parent returns the recorded aggregate, no re-fan-out"
      (is (= result @(core/start-workflow! *instance* :dbos.example/fan-out wf-id {:n 5}))))))

(deftest ^:integration scheduled-heartbeat-test
  (testing "the */2s scheduled heartbeat workflow fires and completes"
    (let [deadline (+ (System/currentTimeMillis) 12000)
          heartbeat? (fn []
                       (seq (query/list-workflows
                             *instance*
                             {:workflow-name "heartbeat" :statuses ["SUCCESS"] :limit 1})))]
      (loop []
        (cond
          (heartbeat?) (is true "observed at least one completed heartbeat run")
          (< (System/currentTimeMillis) deadline) (do (Thread/sleep 500) (recur))
          :else (is false "no heartbeat workflow completed within 12s"))))))
