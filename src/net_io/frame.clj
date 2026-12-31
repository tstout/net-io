(ns net-io.frame
  (:import (java.io ByteArrayOutputStream 
                    EOFException 
                    IOException 
                    InputStream
                    OutputStream
                    ByteArrayInputStream 
                    PushbackReader)
           (java.nio ByteBuffer ByteOrder))
  (:require [clojure.edn :as edn]
            [clojure.java.io :as io]))

(def ^:const magic 0xDEADBEEF)
(def ^:private magic-bytes 4)
(def ^:private length-bytes 4)
(def ^:private frame-header-bytes (+ magic-bytes length-bytes))
(def ^:private default-max-frame-bytes (* 1024 1024))
(def ^:private byte-array-class (class (byte-array 0)))

(declare read-fully! write-length-prefixed-frame!)

(defprotocol FrameCodec
  (read-frame! [codec input]
    "Read one frame, returning nil only at clean EOF between frames.")
  (write-frame! [codec output frame]
    "Write one complete frame to the output stream."))

(defrecord Frame [payload])

(defrecord LengthPrefixedCodec [max-frame-bytes]
  FrameCodec
  (read-frame! [_ input]
    (let [^InputStream input input
          first-byte (.read input)]
      (when-not (= -1 first-byte)
        (let [magic-prefix (byte-array magic-bytes)]
          (aset-byte magic-prefix 0 (unchecked-byte first-byte))
          (read-fully! input magic-prefix 1 (dec magic-bytes))
          (let [magic-buffer (doto (ByteBuffer/wrap magic-prefix)
                               (.order ByteOrder/BIG_ENDIAN))
                received-magic (Integer/toUnsignedLong (.getInt magic-buffer))]
            (when-not (= magic received-magic)
              (throw (IOException.
                       (format "Invalid frame magic: 0x%08X" received-magic))))
            (let [length-prefix (byte-array length-bytes)]
              (read-fully! input length-prefix 0 length-bytes)
              (let [buffer (doto (ByteBuffer/wrap length-prefix)
                             (.order ByteOrder/BIG_ENDIAN))
                payload-length (Integer/toUnsignedLong (.getInt buffer))]
                (when (> payload-length max-frame-bytes)
                  (throw (IOException.
                           (str "Frame data length exceeds limit: "
                                payload-length))))
                (let [payload (byte-array (int payload-length))]
                  (read-fully! input payload 0 (alength payload))
                  (->Frame payload)))))))))
  (write-frame! [codec output message]
    (write-length-prefixed-frame! codec output message)))

(defn- byte-array? [value]
  (and (some? value) (= byte-array-class (class value))))

(defn- read-fully! [^InputStream input ^bytes buffer offset length]
  (let [end (+ offset length)]
    (loop [position offset]
      (when (< position end)
        (let [read-count (.read input buffer position (- end position))]
          (when (= -1 read-count)
            (throw (EOFException. "Stream ended before the frame was complete")))
          (recur (+ position read-count)))))
    buffer))

(defn frame
  "Create a frame, copying the provided payload byte array."
  [payload]
  (when-not (byte-array? payload)
    (throw (IllegalArgumentException. "Frame payload must be a byte array")))
  (->Frame (aclone ^bytes payload)))

(defn- write-length-prefixed-frame!
  [^LengthPrefixedCodec codec ^OutputStream output message]
  (when-not (instance? Frame message)
    (throw (IllegalArgumentException. "Expected a net-io.frame/Frame")))
  (when-not (byte-array? (:payload message))
    (throw (IllegalArgumentException. "Frame payload must be a byte array")))
  (let [^bytes payload (:payload message)
        payload-length (alength payload)]
    (when (> payload-length (:max-frame-bytes codec))
      (throw (IllegalArgumentException.
               (str "Frame data length exceeds limit: " payload-length))))
    (let [header (doto (ByteBuffer/allocate frame-header-bytes)
                   (.order ByteOrder/BIG_ENDIAN))]
      (.putInt header (unchecked-int magic))
      (.putInt header payload-length)
      (.write output (.array header) 0 frame-header-bytes)
      (.write output payload 0 payload-length)))
  nil)

(defn encode-frame
  "Encode a frame into a fresh byte array."
  [codec message]
  (with-open [output (ByteArrayOutputStream.)]
    (write-frame! codec output message)
    (.toByteArray output)))

(defn length-prefixed-codec
  "Create a codec using magic 0xDEADBEEF and a 4-byte unsigned length prefix."
  ([] (length-prefixed-codec {}))
  ([{:keys [max-frame-bytes]
     :or {max-frame-bytes default-max-frame-bytes}}]
   (when-not (and (integer? max-frame-bytes)
                  (<= 0 max-frame-bytes Integer/MAX_VALUE))
     (throw (IllegalArgumentException.
              "max-frame-bytes must be non-negative and fit in a Java array")))
   (->LengthPrefixedCodec max-frame-bytes)))


(defn bytes->edn 
  "Decode a byte array into EDN data."
  [^bytes ba]
  (with-open [r (-> (ByteArrayInputStream. ba)
                    (io/reader :encoding "UTF-8")
                    (PushbackReader.))]
    (edn/read r)))

(defn edn->bytes 
  "Encode EDN data into a byte array."
  [data]
  (with-open [baos (ByteArrayOutputStream.)
              w    (io/writer baos :encoding "UTF-8")]
    (binding [*out*          w
              *print-length* nil
              *print-level*  nil]
      (pr data))
    (.flush w)
    (.toByteArray baos)))


(comment
 
  (edn->bytes {:msg "Hello!"})

  (bytes->edn (edn->bytes {:msg "Hello!"}))

 ;;
 )