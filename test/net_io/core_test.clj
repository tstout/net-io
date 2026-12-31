(ns net-io.core-test
  (:require [clojure.test :refer [deftest is]]
            [net-io.core :as net]))

(deftest public-frame-constructor
  (let [payload (byte-array [1 2])
        message (net/frame payload)]
    (aset-byte payload 0 (byte 9))
    (is (= 1 (aget ^bytes (:payload message) 0)))))
