(ns jepsen.control.net-test
  (:require [clojure [pprint :refer [pprint]]
                     [test :refer :all]]
            [jepsen [control :as c]]
            [jepsen.control.net :as cn]))

(def google-ips
  #{"8.8.8.8" "8.8.4.4"})

(def google-dns
  "dns.google")

(deftest ip-by-local-dns-test
  (is (google-ips (cn/ip-by-local-dns google-dns))))

(deftest ^:integration ip-by-remote-getent-test
  (c/on "n1"
    (is (google-ips (cn/ip-by-remote-getent google-dns)))))

(deftest ip-test
  (is (google-ips (cn/ip google-dns))))
