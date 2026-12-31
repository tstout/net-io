(ns net-io.frame-test
  (:require [clojure.test :refer [deftest is testing]]
            [net-io.frame :as frame])
  (:import (java.io ByteArrayInputStream ByteArrayOutputStream EOFException
                    IOException PipedInputStream PipedOutputStream)
           (java.nio ByteBuffer ByteOrder)
           (java.util Arrays)))

(defn- concatenate [& arrays]
  (with-open [output (ByteArrayOutputStream.)]
    (doseq [^bytes array arrays]
      (.write output array 0 (alength array)))
    (.toByteArray output)))

(deftest length-prefixed-frame-round-trip
  (let [codec (frame/length-prefixed-codec)
        message (frame/frame (byte-array [21 22 23]))
        ^bytes encoded (frame/encode-frame codec message)
        header (doto (ByteBuffer/wrap encoded)
                 (.order ByteOrder/BIG_ENDIAN))
        decoded (frame/read-frame! codec (ByteArrayInputStream. encoded))]
    (is (= [222 173 190 239 0 0 0 3]
           (mapv #(bit-and 0xFF %) (take 8 encoded))))
    (is (= (unchecked-int frame/magic) (.getInt header)))
    (is (= 3 (.getInt header)))
    (is (= [21 22 23] (seq (:payload decoded))))
    (is (nil? (frame/read-frame! codec (ByteArrayInputStream. (byte-array 0)))))))

(deftest reads-fragmented-and-back-to-back-frames
  (let [codec (frame/length-prefixed-codec)
        encoded (concatenate
                  (frame/encode-frame codec
                                      (frame/frame (byte-array [7])))
                  (frame/encode-frame codec
                                      (frame/frame (byte-array [8 9]))))
        fragmented (PipedInputStream. 256)
        writer (PipedOutputStream. fragmented)
        writer-thread
        (Thread/startVirtualThread
          (reify Runnable
            (run [_]
              (doseq [value encoded]
                (.write writer (bit-and (int value) 0xFF))
                (.flush writer)
                (Thread/sleep 1))
              (.close writer))))
        first-frame (frame/read-frame! codec fragmented)
        second-frame (frame/read-frame! codec fragmented)]
    (.join writer-thread)
    (is (= [7] (seq (:payload first-frame))))
    (is (= [8 9] (seq (:payload second-frame))))
    (is (nil? (frame/read-frame! codec fragmented)))))

(deftest rejects-truncated-invalid-and-oversized-frames
  (let [codec (frame/length-prefixed-codec)
        ^bytes encoded (frame/encode-frame codec
                                           (frame/frame (byte-array [1 2 3])))
        truncated-prefix (Arrays/copyOf encoded 6)
        truncated (Arrays/copyOf encoded 9)
        invalid-magic (aclone ^bytes encoded)]
    (aset-byte invalid-magic 0 (byte 0))
    (testing "a partial length prefix is rejected"
      (is (thrown? EOFException
                   (frame/read-frame! codec
                                      (ByteArrayInputStream. truncated-prefix)))))
    (testing "an incorrect magic value is rejected"
      (is (thrown? IOException
                   (frame/read-frame! codec
                                      (ByteArrayInputStream. invalid-magic)))))
    (testing "a partial payload is not mistaken for clean EOF"
      (is (thrown? EOFException
                   (frame/read-frame! codec
                                      (ByteArrayInputStream. truncated)))))
    (testing "the configured payload limit is enforced before allocation"
      (is (thrown? IOException
                   (frame/read-frame! (frame/length-prefixed-codec
                                        {:max-frame-bytes 2})
                                      (ByteArrayInputStream. encoded))))))
    (testing "encoding enforces the same payload limit"
      (is (thrown? IllegalArgumentException
                   (frame/encode-frame (frame/length-prefixed-codec
                                         {:max-frame-bytes 2})
                                       (frame/frame (byte-array [1 2 3])))))))

(deftest accepts-empty-payload
  (let [codec (frame/length-prefixed-codec)
        ^bytes encoded (frame/encode-frame codec (frame/frame (byte-array 0)))
        decoded (frame/read-frame! codec (ByteArrayInputStream. encoded))]
    (is (= 8 (alength encoded)))
    (is (zero? (alength ^bytes (:payload decoded))))))
