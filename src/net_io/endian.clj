(ns net-io.endian
  (:import (java.nio ByteOrder)))

(def ^:private little-endian-host?
  (= ByteOrder/LITTLE_ENDIAN (ByteOrder/nativeOrder)))

(defn htons
  "Convert a host-order 16-bit value to network byte order."
  [value]
  (let [value (unchecked-short value)]
    (if little-endian-host?
      (Short/reverseBytes value)
      value)))

(defn ntohs
  "Convert a network-order 16-bit value to host byte order."
  [value]
  (htons value))

(defn htonl
  "Convert a host-order 32-bit value to network byte order."
  [value]
  (let [value (unchecked-int value)]
    (if little-endian-host?
      (Integer/reverseBytes value)
      value)))

(defn ntohl
  "Convert a network-order 32-bit value to host byte order."
  [value]
  (htonl value))
