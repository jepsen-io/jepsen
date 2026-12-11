(ns jepsen.role
  "Supports tests where each node has a single, distinct role. For instance,
  one node might run ZooKeeper, and the remaining nodes might run Kafka.

  Using this namespace requires the test to have a :roles map, whose keys are
  arbitrary roles, and whose corresponding values are vectors of nodes in the
  test, like so:

     {:mongod [\"n1\" \"n2\"]
      :mongos [\"n3\"]}"
  (:require [clojure.tools.logging :refer [info warn]]
            [dom-top.core :refer [loopr]]
            [jepsen [client :as client]
                    [db :as db]
                    [generator :as gen]
                    [nemesis :as n]]
            [jepsen.generator.context :as gen.ctx]
            [jepsen.nemesis.combined :as nc]
            [clj-commons.slingshot :refer [try+ throw+]])
  (:import (java.util.concurrent CountDownLatch
                                 CyclicBarrier)))

(defn role
  "Takes a test and node. Returns the role for that particular node. Throws if
  the test does not define a role for that node."
  [test node]
  (loopr []
         [[role nodes] (:roles test)
          n nodes]
         (if (= n node)
           role
           (recur))
         (throw+ {:type ::no-role-for-node
                  :node node
                  :roles (:roles test)})))

(defn nodes
  "Returns a vector of nodes associated with a given role, in test order. Right
  now this returns nil when given a role not in the roles map. I'm not sure if
  that's more or less useful than throwing. This may change."
  [test role]
  (get (:roles test) role))

(defn restrict-test
  "Takes a barriers atom (a map of node to CyclicBarrier), a test map and a
  role. Returns a version of the test map where the :nodes are only those for
  this specific role, and the :barrier is replaced by a fresh CyclicBarrier for
  the appropriate number of nodes."
  ([barriers-atom role test]
   (let [nodes (nodes test role)
         barrier (get @barriers-atom role)]
     (when-not (instance? CyclicBarrier barrier)
       (throw (IllegalStateException.
                (str "Missing a barrier for role " (pr-str role)
                     " (barriers are " (pr-str @barriers-atom) ")"))))
     (assoc test
            :nodes       nodes
            :barrier     barrier))))

(defn init-barriers!
  "Lazily initializes a barriers atom with a test. This atom is a map of roles
  to CyclicBarriers for that role."
  [test barriers]
  (when-not @barriers
    (->> (:roles test)
         (map (fn make-barrier [[role nodes]]
                (let [n (count nodes)]
                  (when-not (pos? n)
                    (throw (IllegalArgumentException.
                             (str "No nodes for role " (pr-str role)
                                  " (roles are " (pr-str (:roles test)) ")"))))
                  [role (CyclicBarrier. n)])))
         (into {})
         (compare-and-set! barriers nil))))

(defmacro db-helper*
  "We have to figure out the role, db, and restricted test for every single fn.
  This anaphoric macro binds these variables to strip out boilerplate. Only for
  use in DB below, or when writing your own DB and you use *exactly* the form
  below."
  [& body]
  `(let [~'role (role ~'test ~'node)
         ~'db-map (or (get ~'dbs ~'role)
                      (throw+ {:type ::no-db-for-role
                               :role ~'role
                               :dbs  ~'dbs}))
         ~'db (:db ~'db-map)
         ~'test (restrict-test ~'barriers ~'role ~'test)]
     ~@body))

(defn await-db-setup
  "Takes a role DB and a role, and blocks until that role has completed all its
  calls to setup!"
  [db role]
  (let [^CountDownLatch latch (get @(:latches db) role)]
    ; TODO: add parameterizable timeouts; I'm sure we'll get stuck here
    ; some time.
    (.await latch)))

(defrecord DB
  [dbs       ; A map of roles to {:db DB, :deps [...]} maps
   barriers  ; An atom of roles to CyclicBarriers for each role. This is lazily
             ; initialized the first time we see the test.
   latches]  ; An atom of roles to CountDownLatch for each role's setup
             ; phase. This is lazily initialized the first time we see the
             ; test.

  db/DB
  (setup! [this test node]
    ; Init latches
    (when-not @latches
      (->> (:roles test)
           (map (fn make-latch [[role nodes]]
                  (let [n (count nodes)]
                    (assert (pos? n))
                    [role (CountDownLatch. (count nodes))])))
           (into {})
           (compare-and-set! latches nil)))
    (init-barriers! test barriers)
    (let [latches @latches]
      (db-helper*
        ; Wait for any dependencies
        (doseq [dep-role (:deps db-map)]
          (info (pr-str role) "waiting for setup of" (pr-str dep-role))
          (await-db-setup this dep-role))
        ; Set up DB
        (db/setup! db test node)
        ; And notify our latch
        (.countDown ^CountDownLatch (get latches role)))))

  (teardown! [_ test node]
    (init-barriers! test barriers)
    (db-helper* (db/teardown! db test node)))

  db/Kill
  (kill! [_ test node] (db-helper* (db/kill! db test node)))
  (start! [_ test node] (db-helper* (db/start! db test node)))

  db/Pause
  (pause!  [_ test node] (db-helper* (db/pause! db test node)))
  (resume! [_ test node] (db-helper* (db/resume! db test node)))

  db/Primary
  (primaries [db test]
    (let [test-nodes (set (:nodes test))]
      ; Call for each role, then combine
      (->> (:roles test)
           (mapcat (fn [[role nodes]]
                     ; When you ask a database for primaries, you might be a
                     ; restricted nemesis asking in the context of a specific
                     ; role. When that happens, you'll provide a test map with
                     ; a restricted set of nodes. We *only* want those roles!
                     (when (some test-nodes nodes)
                       (let [db (:db (get dbs role))]
                         (when (satisfies? db/Primary db)
                           (let [test (restrict-test barriers role test)]
                             (db/primaries db test)))))))
           (into []))))

  ; Setup-primary! always uses the first node; we do that for each role
  ; independently iff they support Primary.
  (setup-primary! [db test node]
    (->> (:roles test)
         keys
         (mapv (fn [role]
                 (let [db   (:db (get dbs role))
                       test (restrict-test barriers role test)]
                   (when (satisfies? db/Primary db)
                     (db/setup-primary! db test (first (:nodes test)))))))))


  db/LogFiles
  (log-files [db test node]
    (db-helper* (db/log-files db test node))))

(defn db
  "Takes a map of role -> DB and creates a composite DB which implements the
  full suite of DB protocols. Setup! on this DB calls the setup! for that
  particular role's DB for that node, with a restricted test, and so
  on.

  DBs can also be maps of the following form:

      {:db    A jepsen.db.DB
       :deps  [:role1, ...], a collection of roles this DB depends on.}

  `setup!` proceeds concurrently on as many nodes as possible, but only when
  every dependency's setup! has completed on every node."
  [dbs]
  (DB. (->> dbs
            (map (fn expand-dbs [[role db]]
                   (cond (satisfies? db/DB db)
                         [role {:db db}]

                         (and (map? db) (satisfies? db/DB (:db db)))
                         [role db]

                         true
                         (throw (IllegalArgumentException.
                                  (str "Role " (pr-str role) " should have been a DB or a map like {:db (DB.), :deps [:role1 ...]}, but we received " (pr-str db)))))))
            (into {}))
       (atom nil)   ; Barriers
       (atom nil))) ; Setup latches

(defrecord RestrictedClient [role client]
  client/Client
  (open! [this test node]
    (let [node-index  (.indexOf ^java.util.List (:nodes test) node)
          role-nodes  (nodes test role)
          _           (assert (pos? (count role-nodes))
                              (str "No nodes for role " (pr-str role)
                                   " (roles are " (pr-str (:roles test))))
          node        (nth role-nodes (mod node-index (count role-nodes)))]
      (client/open! client test node))))

(defn restrict-client
  "DEPRECATED. Use jepsen.role/restrict-generator instead. This made sense
  initially, but it broke a long-standing convention in Jepsen that with `n`
  nodes, process `i` maps to the `(mod i n)`-th node. I've decided it's a
  better tradeoff to use restrict-generator instead; we'll leave some threads
  idle, but it significantly simplifies things, and predictability is good.

  ---

  Your test has nodes with different roles, but only one role is client-facing.

  Wraps a jepsen Client `c` in a new Client specific to the given role. This
  client responds *only* to (client/open! wrapper test node). Instead of
  connecting to the given node, calls `(client/open! c test node'), where node'
  is a node with the given role.

  Note that this wrapper evaporates after open!; the inner client takes over
  thereafter. Calls to `invoke!` etc go directly to the inner client and will
  receive the full test map, rather than a restricted one. This may come back
  to bite us later, in which case we'll change."
  [role client]
  (warn "DEPRECATED. jepsen.role/restrict-client turned out to be a bad idea; use jepsen.role/restrict-generator instead. While restrict-client is still here for compatibility, it will silently cause `gen/each-node` and `gen/with-node` to map operations to the wrong nodes.")
  (RestrictedClient. role client))

(defrecord RestrictedClient2 [role client]
  client/Client
  (open! [this test node]
    (let [role-nodes  (nodes test role)
          _           (assert (pos? (count role-nodes))
                              (str "No nodes for role " (pr-str role)
                                   " (roles are " (pr-str (:roles test))))]
      (if (some #{node} role-nodes)
        (client/open! client test node)
        client/noop))))

(defn restrict-client-2
  "This is the new restrict-client. It takes a role and a client, and returns a
  client which, when opened, only opens the client when the node belongs to
  that role. Otherwise, open returns a noop client.

  We'll rename this in the next major release, once restrict-client's
  deprecation is done."
  [role client]
  (RestrictedClient2. role client))

(defrecord RestrictedNemesis [role     ; e.g. :storage
                              barriers ; Atom of role -> CyclicBarrier
                              nemesis] ; Inner nemesis
  n/Reflection
  (fs [_] (n/fs nemesis))

  n/Nemesis
  (setup! [this test]
    (init-barriers! test barriers)
    (RestrictedNemesis. role barriers
                        (n/setup! nemesis (restrict-test barriers role test))))

  (invoke! [this test op]
    (n/invoke! nemesis (restrict-test barriers role test) op))

  (teardown! [this test]
    (init-barriers! test barriers)
    (n/teardown! nemesis (restrict-test barriers role test))))

(defn restrict-nemesis
  "Wraps a Nemesis in a new one restricted to a specific role. Calls to the
  underlying nemesis receive a restricted test map."
  [role nemesis]
  (RestrictedNemesis. role (atom nil) nemesis))

(defn restricted-generator-thread-filter
  "Computes the generator thread filter for a role, given a test and context."
  [test role ctx]
  (let [^java.util.List nodes (:nodes test)
        ; How many nodes total?
        n                     (count nodes)
        ; Which means threads should be some multiple of these indices
        base-indices  (->> (get (:roles test) role)
                           (map (fn [node]
                                     (.indexOf nodes node)))
                           set)]
  (gen.ctx/make-thread-filter
    (fn filter [thread]
      (if (integer? thread)
        (contains? base-indices (mod thread n))
        ; All other threads pass through
        true)))))

(defrecord RestrictedGenerator [role barriers thread-filter gen]
  gen/Generator
  (op [this test ctx]
    (init-barriers! test barriers)
    (let [thread-filter (or thread-filter
                            (restricted-generator-thread-filter test role ctx))
          ctx           (thread-filter ctx)]
      (when-let [[op gen'] (gen/op gen (restrict-test barriers role test) ctx)]
        [op (RestrictedGenerator. role barriers thread-filter gen')])))

  (update [this test ctx event]
    (init-barriers! test barriers)
    (let [thread-filter (restricted-generator-thread-filter test role ctx)
          ctx           (thread-filter ctx)]
      (RestrictedGenerator.
        role
        barriers
        thread-filter
        (gen/update gen
                    (restrict-test barriers role test)
                    ctx
                    event)))))

(defn restrict-generator
  "Restricts a generator to act on a specific role. Filters the context such
  that it only includes integer thread which map to the nodes for that role,
  plus non-integer threads."
  [role gen]
  (when gen
    (RestrictedGenerator. role (atom nil) nil gen)))

(defn restrict-nemesis-package
  "Restricts a jepsen.nemesis.combined package to act purely on a single role.
  Both the nemesis and generator are wrapped to restrict their test maps.
  generators too. Operations in this package have their operation `:f`s lifted
  to `:f [role f]`. Also adds a :role key to the package, for your use later."
  [role package]
  (-> package
      (assoc :role      role
             :generator (restrict-generator role (:generator package))
             :final-generator (restrict-generator
                                role (:final-generator package))
             :nemesis   (restrict-nemesis role (:nemesis package)))
      (->> (nc/f-map (partial vector role)))))
