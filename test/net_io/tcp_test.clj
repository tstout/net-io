(ns net-io.tcp-test
  (:require [clojure.test :refer [deftest is]]
            [net-io.core :as net])
  (:import (java.lang AutoCloseable)
           (java.net InetSocketAddress Socket SocketTimeoutException)
           (java.util.concurrent LinkedBlockingQueue TimeUnit)))

(deftest blocking-tcp-connection-exchanges-frames
  (let [response (promise)
        errors (atom [])
        on-error (fn [_ error] (swap! errors conj error))]
    (with-open [^AutoCloseable server (net/listen! {:port 0
                                                    :on-frame (fn [connection message]
                                                                (net/send! connection message))
                                                    :on-error on-error})]
      (with-open [^AutoCloseable client (net/connect! "127.0.0.1"
                                                      (net/local-port server)
                                                      {:on-frame (fn [_ message]
                                                                   (deliver response message))
                                                       :on-error on-error})]
        (net/send! client (net/frame (byte-array [31 32 33])))
        (let [received (deref response 3000 ::timeout)]
          (is (not= ::timeout received))
          (when-not (= ::timeout received)
            (is (= [31 32 33] (seq (:payload received))))))))
    (is (empty? @errors))))

(deftest concurrent-sends-remain-separate-frames
  (let [frame-count 24
        received (LinkedBlockingQueue.)]
    (with-open [^AutoCloseable server (net/listen! {:port 0
                                                    :on-frame (fn [_ message]
                                                                (.put received message))})]
      (with-open [^AutoCloseable client (net/connect! "127.0.0.1"
                                                      (net/local-port server)
                                                      {:on-frame (fn [_ _] nil)})]
        (let [sends (doall
                      (for [type (range frame-count)]
                        (future
                          (net/send! client
                                     (net/frame (byte-array [(byte type)]))))))]
          (doseq [send sends] @send)
          (let [messages (mapv (fn [_]
                                 (.poll received 3 TimeUnit/SECONDS))
                               (range frame-count))]
            (is (every? some? messages))
            (is (= (set (range frame-count))
                   (set (map #(bit-and 0xFF (aget ^bytes (:payload %) 0))
                             messages))))))))))

(deftest absolute-frame-read-deadline-closes-slow-frame
  (let [error (promise)]
    (with-open [^AutoCloseable server (net/listen! {:port 0
                                                    :frame-timeout-ms 200
                                                    :on-frame (fn [_ _] nil)
                                                    :on-error (fn [_ exception]
                                                                (deliver error exception))})]
      (with-open [^Socket peer (Socket.)]
        (.connect peer
                  (InetSocketAddress. "127.0.0.1"
                                      (int (net/local-port server))))
        (.write (.getOutputStream peer) (byte-array [0]))
        (.flush (.getOutputStream peer))
        (let [result (deref error 3000 ::timeout)]
          (is (instance? SocketTimeoutException result)))))))
