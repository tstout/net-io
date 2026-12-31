(ns net-io.endian-test
  (:require [clojure.test :refer [deftest is]]
            [net-io.endian :as endian])
  (:import (java.nio ByteOrder)))

(deftest host-network-conversions
  (let [little-endian? (= ByteOrder/LITTLE_ENDIAN (ByteOrder/nativeOrder))
        expected-short (if little-endian? 0x3412 0x1234)
        expected-int (if little-endian? 0x78563412 0x12345678)]
    (is (= (unchecked-short expected-short) (endian/htons 0x1234)))
    (is (= (unchecked-short 0x1234)
           (endian/ntohs (endian/htons 0x1234))))
    (is (= (unchecked-int expected-int) (endian/htonl 0x12345678)))
    (is (= (unchecked-int 0x12345678)
           (endian/ntohl (endian/htonl 0x12345678))))))
