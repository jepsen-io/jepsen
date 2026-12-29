(ns jepsen.store.fressian
  "Supports serialization of various Jepsen datatypes via Fressian."
  (:require [bifurcan-clj [core :as b]
                          [int-map :as bim]
                          [list :as bl]
                          [map :as bm]
                          [set :as bs]]
            [clojure.data.fressian :as fress]
            [clojure.java.io :as io]
            [clojure [datafy :refer [datafy]]
                     [walk :as walk]]
            [clojure.tools.logging :refer [info warn]]
            [java-time.api :as time]
            [jepsen [history]
                    [print :refer [pprint]]
                    [util :as util]]
            [multiset.core :as multiset]
            [clj-commons.slingshot :refer [try+ throw+]])
  (:import (java.io ByteArrayOutputStream
                    Closeable)
           (java.time Instant)
           (java.util AbstractList
                      Collections
                      HashMap)
           (jepsen.history Op)
           (jepsen.store FressianReader)
           (org.fressian.handlers ConvertList
                                  WriteHandler
                                  ReadHandler)
           (multiset.core MultiSet)))

(def write-handlers*
  (-> {clojure.lang.Atom
       {"atom" (reify WriteHandler
                 (write [_ w a]
                   (.writeTag    w "atom" 1)
                   (.writeObject w @a)))}

       clojure.lang.PersistentHashSet
       {"persistent-hash-set" (reify WriteHandler
                                (write [_ w set]
                                  (.writeTag w "persistent-hash-set" 1)
                                  (.writeObject w (seq set))))}

       clojure.lang.PersistentTreeSet
       {"persistent-sorted-set" (reify WriteHandler
                                  (write [_ w set]
                                    (.writeTag w "persistent-sorted-set" 1)
                                    (.writeObject w (seq set))))}

       clojure.lang.MapEntry
       {"map-entry" (reify WriteHandler
                      (write [_ w e]
                        (.writeTag    w "map-entry" 2)
                        (.writeObject w (key e))
                        (.writeObject w (val e))))}

       io.lacuna.bifurcan.IntMap
       {"io.lacuna.bifurcan.IntMap"
        (reify WriteHandler
          (write [_ w m]
            (.writeTag w "io.lacuna.bifurcan.IntMap" 1)
            (.writeInt w (b/size m))
            (let [iter (.iterator ^Iterable m)]
              (while (.hasNext iter)
                (let [pair (.next iter)]
                  (.writeInt w (long (bm/key pair)))
                  (.writeObject w (bm/value pair)))))))}


       io.lacuna.bifurcan.List
       {"io.lacuna.bifurcan.List"
        (reify WriteHandler
          (write [_ w l]
            (.writeTag w "io.lacuna.bifurcan.List" 1)
            (.writeInt w (b/size l))
            (let [iter (.iterator ^Iterable l)]
              (while (.hasNext iter)
                (let [x (.next iter)]
                  (.writeObject w x))))))}

       io.lacuna.bifurcan.Map
       {"io.lacuna.bifurcan.Map"
        (reify WriteHandler
          (write [_ w m]
            (.writeTag w "io.lacuna.bifurcan.Map" 1)
            (.writeInt w (b/size m))
            (let [iter (.iterator ^Iterable m)]
              (while (.hasNext iter)
                (let [pair (.next iter)]
                  (.writeObject w (bm/key pair))
                  (.writeObject w (bm/value pair)))))))}

       io.lacuna.bifurcan.Set
       {"io.lacuna.bifurcan.Set"
        (reify WriteHandler
          (write [_ w s]
            (.writeTag w "io.lacuna.bifurcan.Set" 1)
            (.writeInt w (b/size s))
            (let [iter (.iterator ^Iterable s)]
              (while (.hasNext iter)
                (.writeObject w (.next iter))))))}

       io.lacuna.bifurcan.SortedMap
       {"io.lacuna.bifurcan.SortedMap"
        (reify WriteHandler
          (write [_ w m]
            (.writeTag w "io.lacuna.bifurcan.SortedMap" 1)
            (.writeInt w (b/size m))
            (let [iter (.iterator ^Iterable m)]
              (while (.hasNext iter)
                (let [pair (.next iter)]
                  (.writeObject w (bm/key pair))
                  (.writeObject w (bm/value pair)))))))}

       java.lang.Throwable
       {"throwable" (reify WriteHandler
                      (write [_ w e]
                        (warn e "Can't fully serialize Throwable as Fressian")
                        (.writeTag w "throwable" 1)
                        (.writeObject w (datafy e))))}

      java.time.Instant
      {"instant" (reify WriteHandler
                   (write [_ w instant]
                     (.writeTag w "instant" 1)
                     (.writeObject w (.toString instant))))}

      java.time.OffsetDateTime
      {"offset-date-time" (reify WriteHandler
                            (write [_ w t]
                              (.writeTag    w "offset-date-time" 1)
                              (.writeObject w (time/format
                                                :iso-offset-date-time t))))}

       jepsen.history.Op
       {"jepsen.history.Op" (reify WriteHandler
                              (write [_ w op]
                                ; We cache type and f. Thought about process,
                                ; but I think they might be too
                                ; high-cardinality.
                                (.writeTag    w "jepsen.history.Op" 7)
                                (.writeInt    w (.index    ^Op op))
                                (.writeInt    w (.time     ^Op op))
                                (.writeObject w (.type     ^Op op) true)
                                (.writeObject w (.process  ^Op op))
                                (.writeObject w (.f        ^Op op) true)
                                (.writeObject w (.value    ^Op op))
                                (.writeObject w (.__extmap ^Op op))))}

       multiset.core.MultiSet
       {"multiset" (reify WriteHandler
                     (write [_ w set]
                       (.writeTag     w "multiset" 1)
                       (.writeObject  w (multiset/multiplicities set))))}}

      (merge fress/clojure-write-handlers)))

(def write-handlers
  (-> write-handlers*
      fress/associative-lookup
      fress/inheritance-lookup))

(def read-handlers*
  (-> {"atom"      (reify ReadHandler
                     (read [_ rdr tag component-count]
                       (atom (.readObject rdr))))

       "date-time" (reify ReadHandler
                     (read [_ rdr tag component-count]
                       (time/offset-date-time (.readObject rdr))))

       "persistent-hash-set" (reify ReadHandler
                               (read [_ rdr tag component-count]
                                 (assert (= 1 component-count))
                                 (into #{} (.readObject rdr))))

       "persistent-sorted-set" (reify ReadHandler
                                 (read [_ rdr tag component-count]
                                   (assert (= 1 component-count))
                                   (into (sorted-set) (.readObject rdr))))

       "io.lacuna.bifurcan.IntMap"
       (reify ReadHandler
         (read [_ rdr tag component-count]
           (let [n (.readInt rdr)]
             (if (= 0 n)
               (bim/int-map)
               (loop [n n
                      m (b/linear (bim/int-map))]
                 (if (= 0 n)
                   (b/forked m)
                   (recur (dec n)
                          (bim/put m (.readInt rdr) (.readObject rdr)))))))))

       "io.lacuna.bifurcan.List"
       (reify ReadHandler
         (read [_ rdr tag component-count]
           (let [n (.readInt rdr)]
             (if (= 0 n)
               bl/empty
               (loop [n n
                      l (b/linear bl/empty)]
                 (if (= 0 n)
                   (b/forked l)
                   (recur (dec n)
                          (bl/add-last l (.readObject rdr)))))))))

       "io.lacuna.bifurcan.Map"
       (reify ReadHandler
         (read [_ rdr tag component-count]
           (let [n (.readInt rdr)]
             (if (= 0 n)
               bm/empty
               (loop [n n
                      m (b/linear bm/empty)]
                 (if (= 0 n)
                   (b/forked m)
                   (recur (dec n)
                          (bm/put m (.readObject rdr) (.readObject rdr)))))))))

       "io.lacuna.bifurcan.Set"
       (reify ReadHandler
         (read [_ rdr tag component-count]
           (let [n (.readInt rdr)]
             (if (= 0 n)
               bs/empty
               (loop [n n
                      s (b/linear bs/empty)]
                 (if (= 0 n)
                   (b/forked s)
                   (recur (dec n)
                          (bs/add s (.readObject rdr)))))))))

       "io.lacuna.bifurcan.SortedMap"
       (reify ReadHandler
         (read [_ rdr tag component-count]
           (let [n (.readInt rdr)]
             (if (= 0 n)
               (bm/sorted-map)
               (loop [n n
                      m (b/linear (bm/sorted-map))]
                 (if (= 0 n)
                   (b/forked m)
                   (recur (dec n)
                          (bm/put m (.readObject rdr) (.readObject rdr)))))))))


       "jepsen.history.Op" (reify ReadHandler
                             (read [_ r tag component-count]
                               (assert (= 7 component-count))
                               (Op. (.readInt r)    ; index
                                    (.readInt r)    ; time
                                    (.readObject r) ; type
                                    (.readObject r) ; process
                                    (.readObject r) ; f
                                    (.readObject r) ; value
                                    nil             ; meta
                                    (.readObject r) ; extmap
                                    )))

       "map-entry" (reify ReadHandler
                     (read [_ rdr tag component-count]
                       (clojure.lang.MapEntry. (.readObject rdr)
                                               (.readObject rdr))))

       "multiset" (reify ReadHandler
                    (read [_ rdr tag component-count]
                      (multiset/multiplicities->multiset
                        (.readObject rdr))))

       "instant" (reify ReadHandler
                   (read [_ rdr tag component-count]
                     (Instant/parse (.readObject rdr))))

       "vec" (reify ReadHandler
               (read [_ rdr tag component-count]
                 (vec (.readObject rdr))))

       "offset-date-time" (reify ReadHandler
                           (read [_ rdr tag component-count]
                             (time/offset-date-time (.readObject rdr))))
       }

      (merge fress/clojure-read-handlers)))

(def read-handlers
  (fress/associative-lookup read-handlers*))

(defn postprocess-fressian
  "DEPRECATED: we now decode vectors directly in the Fressian reader.

  Fressian likes to give us ArrayLists, which are kind of a PITA when you're
  used to working with vectors.

  We now write sequential types as their own vector wrappers, which means this
  is not necessary going forward, but I'm leaving this in place in case you
  have historical tests you need to re-process."
  [obj]
  (info "jepsen.store.fressian/postprocess-fressian is no longer necessary; our reader decodes lists directly as vectors.")
  (walk/prewalk (fn transform [x]
                  (cond (instance? clojure.lang.Atom x)
                        (atom (postprocess-fressian @x))

                        (instance? AbstractList x)
                        (vec x)

                        :else x))
                obj))

(defn reader
  "Creates a Fressian reader given an InputStream. Options:

    :handlers   Read handlers"
  ([input-stream]
   (reader input-stream {}))
  ([input-stream opts]
   (FressianReader. input-stream
                    (:handlers opts read-handlers)
                    false)))

(defn writer
  "Creates a Fressian writer given an OutputStream. Options:

    :handlers   Write handlers"
  ([output-stream]
   (writer output-stream {}))
  ([output-stream opts]
   (fress/create-writer output-stream
                        :handlers (:handlers opts write-handlers))))

(defn write-object+
  "Takes options for `writer`, a Fressian writer, and an object `x`. Writes `x`
  object to the given writer. If the write fails due to an unknown handler,
  backs up, traverses the structure of `x`, and determines the path to the
  specific part which could not be serialized, throwing a more specific error.
  Uses `writer-opts` to create new writers for this debugging process, if
  necessary."
  ([writer-opts writer x]
   (try (fress/write-object writer x)
        (catch IllegalArgumentException e
          (if (re-find #"^Cannot write .+ as tag null" (.getMessage e))
            (do (write-object+ writer-opts writer [] x)
                ; Uh, if we got here, something went wrong
                (throw+ {:type ::not-fressian-serializable-not-reproducible
                         :class (class x)
                         :x     x}
                        e))
            ; Some other exception
            (throw e)))))
  ; Debugging path
  ([writer-opts _ path x]
   (if-let [e (with-open [; Make a writer
                          bos (ByteArrayOutputStream.)
                          w   ^Closeable (writer bos writer-opts)]
                ; Try writing x
                (try (fress/write-object w x)
                     nil
                     (catch IllegalArgumentException e e)))]
     ; Can't write this!
     (or (cond ; For sequential collections, try each index in turn
           (sequential? x)
           (->> x
                (map-indexed (fn seq-traversal [i x]
                               (write-object+ writer-opts writer
                                              (conj path i) x)))
                (remove nil?)
                first)

           ; For maps, try each key
           (map? x)
           (->> x
                (map (fn map-traversal [[k x]]
                       (write-object+ writer-opts nil (conj path k) x)))
                (remove nil?)
                first)

           ; Not traversable; this is the end!
           true
           false)
         ; Either this was non-traversable OR every piece of this collection
         ; was serializable.
         (throw+ {:type   ::not-fressian-serializable
                  :path   path
                  :class  (class x)
                  :object x}
                 e))
     ; Can write this; move on.
     nil)))
