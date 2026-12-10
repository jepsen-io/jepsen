(ns jepsen.nemesis.combined-test
  (:require [clojure [pprint :refer [pprint]]
                     [test :refer :all]]
            [jepsen [common-test :refer [quiet-logging]]
                    [core :as jepsen]
                    [db :as db]
                    [generator :as gen]
                    [random :as rand]
                    [util :as util]]
            [jepsen.generator [interpreter :as interpreter]
                              [interpreter-test :as it]
                              [test :as gt]]
            [jepsen.nemesis.combined :refer :all]))

(use-fixtures :once quiet-logging)

(defn first-primary-db
  "A database whose primary is always \"n1\""
  []
  (reify db/DB
    (setup! [this test node]
      )

    (teardown! [this test node]
      )

    db/Kill
    (kill! [this test node] :killed)
    (start! [this test node] :started)

    db/Pause
    (pause! [this test node] :pause)
    (resume! [this test node] :resume)

    db/Primary
    (primaries [this test]
      ["n1"])))

(deftest partition-package-gen-test
  (let [check-db (fn [db primaries?]
                   (let [pkg (partition-package {:faults   #{:partition}
                                                 :interval 3/100
                                                 :db       db})
                         n   10 ; Op count
                         gen (gen/nemesis (gen/limit n (:generator pkg)))
                         test (assoc it/base-test
                                     :name       "nemesis.combined partition-package-gen-test"
                                     :client     (it/ok-client)
                                     :nemesis    (it/info-nemesis)
                                     :generator  gen)
                         ; Generate some ops
                         h   (:history (jepsen/run! test))]
                     ; Should be alternating start/stop ops
                     (is (= (take (* 2 n)
                                  (cycle [:start-partition :start-partition
                                          :stop-partition  :stop-partition]))
                            (map :f h)))
                     ; Ensure we generate valid target values
                     (let [targets (cond-> #{:one :minority-third :majority
                                             :majorities-ring}
                                     primaries? (conj :primaries))]
                       (is (->> (filter (comp #{:stop-partition} :f) h)
                                (map :value)
                                (every? nil?)))
                       (is (->> (filter (comp #{:start-partition} :f) h)
                                (map :value)
                                (every? targets))))))]
    (testing "no primaries"
      (check-db db/noop false))

    (testing "primaries"
      (check-db (first-primary-db) true))))

(deftest package-gen-test
  (rand/with-seed 2 ; nemesis-packages will make some random choices up front
    (let [packages (nemesis-packages {:faults #{:partition :kill :clock}
                                      :db     (first-primary-db)
                                      :interval 2/1000000})
          h (->> (package-gen 10/1000000 packages)
                 gen/nemesis
                 (gen/limit 50)
                 gt/perfect*
                 ; We only care about the invocations (which are :info for nemeses)
                 (partition 1 2)
                 (map first))]
      (is (= [
              [0 :start-partition]
              [2118 :stop-partition]
              [4470 :start-partition]
              [8124 :stop-partition]
              [10719 :start-partition]
              ; Shift to clock/partition
              [10729 :stop-partition]
              [10739 :check-clock-offsets]
              [11101 :stop-partition]
              [12104 :start-partition]
              [15636 :stop-partition]
              [16167 :bump-clock]
              [16181 :reset-clock]
              [17709 :reset-clock]
              [17898 :strobe-clock]
              [20004 :start-partition]
              [20014 :reset-clock]
              [20024 :stop-partition]
              ; Shift to kill/clock/partition
              [20034 :kill]
              [20044 :strobe-clock]
              [20735 :bump-clock]
              [20848 :bump-clock]
              [20897 :reset-clock]
              [21527 :start]
              [22021 :stop-partition]
              [22317 :kill]
              [22617 :start]
              [24133 :kill]
              [25209 :start-partition]
              [25604 :stop-partition]
              [26716 :start-partition]
              [26970 :stop-partition]
              [27712 :bump-clock]
              [29498 :bump-clock]
              [29680 :start]
              [29709 :kill]
              [31306 :start-partition]
              [31316 :start]
              ; Shift to kill/clock
              [31326 :stop-partition]
              [31336 :reset-clock]
              [31363 :bump-clock]
              [33883 :strobe-clock]
              [34292 :start]
              [34436 :kill]
              [35452 :start]
              [35466 :stop-partition]
              [36202 :kill]
              [39093 :start]
              [39325 :strobe-clock]
              [39335 :reset-clock]
              [40514 :kill]
             ]
             ; We really just want to see the balance of ops shifting over time
             (map (juxt :time :f) h))))))
