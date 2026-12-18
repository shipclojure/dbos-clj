(ns dbos.client-test
  (:require
   [clojure.test :refer [deftest is testing use-fixtures]]
   [dbos.client :as client]
   [dbos.core :as core]
   [dbos.query :as query]
   [dbos.test-system :as test-system])
  (:import
   (dev.dbos.transact DBOSClient)
   (org.postgresql.ds PGSimpleDataSource)))

;; DBOSClient reads the system schema version on construction, so these need
;; the live test database — the fixture boots the example system, which also
;; makes sure DBOS's system schema exists.
(use-fixtures :once test-system/with-example-system)

(defn- datasource
  [{:keys [database-url db-user db-password]}]
  (doto (PGSimpleDataSource.)
    (.setURL database-url)
    (.setUser db-user)
    (.setPassword db-password)))

(defn- client-app-name
  "Build a client from `opts`, check it can query, and return its
  application name."
  [opts]
  (with-open [^DBOSClient c (client/create-client opts)]
    (is (nil? (query/get-workflow-status c "no-such-workflow")))
    (.applicationName c)))

(deftest ^:integration create-client-ctor-selection-test
  (let [url-opts (test-system/db-config)
        ds-opts {:datasource (datasource url-opts)}]
    (doseq [[source base] [[:database-url url-opts] [:datasource ds-opts]]]
      (testing (str source " without the new keys keeps the legacy ctor")
        (is (nil? (client-app-name base))))

      (testing (str source " with :use-listen-notify? only")
        (is (nil? (client-app-name (assoc base :use-listen-notify? true))))
        (is (nil? (client-app-name (assoc base :use-listen-notify? false)))))

      (testing (str source " with :application-name only")
        (is (= "app-a" (client-app-name (assoc base :application-name "app-a")))))

      (testing (str source " with a blank :application-name treats it as absent")
        (is (nil? (client-app-name (assoc base :application-name "  ")))))

      (testing (str source " with both :application-name and :use-listen-notify?")
        (is (= "app-b" (client-app-name (assoc base
                                               :application-name "app-b"
                                               :use-listen-notify? true))))
        (is (= "app-c" (client-app-name (assoc base
                                               :application-name "app-c"
                                               :use-listen-notify? false)))))

      (testing (str source " with a blank :application-name and :use-listen-notify?")
        (is (nil? (client-app-name (assoc base
                                          :application-name ""
                                          :use-listen-notify? true))))))))

(deftest ^:integration client-missing-queue-error-type-test
  (testing "the client keeps :dbos.client/missing-queue, via both enqueue fns"
    (with-open [^DBOSClient c (client/create-client (test-system/db-config))]
      (doseq [enqueue! [client/enqueue-workflow! core/enqueue-workflow!]]
        (is (= :dbos.client/missing-queue
               (try (enqueue! c :my.ns/wf "wf-no-queue" {})
                    (catch clojure.lang.ExceptionInfo e (:error/type (ex-data e))))))))))
