(ns net-io.tcp
  (:require [clojure.tools.logging :as log]
            [net-io.frame :as frame])
  (:import (java.io IOException InputStream OutputStream)
           (java.lang AutoCloseable)
           (java.net InetAddress InetSocketAddress ServerSocket Socket
                     SocketException SocketTimeoutException)
           (java.util.concurrent ConcurrentHashMap Executors RejectedExecutionException
                                ExecutorService ScheduledExecutorService Semaphore
                                ThreadFactory TimeUnit)
           (java.util.concurrent.atomic AtomicBoolean AtomicInteger)))

(declare close!)

(defrecord TcpConnection
  [^Socket socket codec ^InputStream input ^OutputStream output write-lock
   ^AtomicBoolean closed on-frame on-error on-close frame-timeout-ms]
  AutoCloseable
  (close [connection] (close! connection)))

(defrecord TcpServer
  [^ServerSocket socket ^ExecutorService executor connections
   ^AtomicBoolean closed codec
   on-frame on-error on-close ^Semaphore connection-slots socket-options]
  AutoCloseable
  (close [server] (close! server)))

(defonce ^:private frame-deadline-scheduler
  (Executors/newSingleThreadScheduledExecutor
    (reify ThreadFactory
      (newThread [_ runnable]
        (doto (Thread. ^Runnable runnable "net-io-frame-deadline")
          (.setDaemon true))))))

(defn- default-on-error [_ error]
  (log/error error "net-io TCP error"))

(defn- report-error! [handler connection error]
  (handler connection error))

(defn- codec! [options]
  (let [codec (get options :codec (frame/length-prefixed-codec))]
    (when-not (satisfies? frame/FrameCodec codec)
      (throw (IllegalArgumentException. ":codec must satisfy net-io.frame/FrameCodec")))
    codec))

(defn- handler! [options key]
  (let [handler (get options key)]
    (when-not (ifn? handler)
      (throw (IllegalArgumentException. (str key " must be a function"))))
    handler))

(defn- optional-handler [options key]
  (let [handler (get options key)]
    (when (and (some? handler) (not (ifn? handler)))
      (throw (IllegalArgumentException. (str key " must be a function"))))
    handler))

(defn- connection
  [^Socket socket codec on-frame on-error on-close frame-timeout-ms]
  (->TcpConnection socket
                   codec
                   (.getInputStream socket)
                   (.getOutputStream socket)
                   (Object.)
                   (AtomicBoolean. false)
                   on-frame
                   on-error
                   on-close
                   frame-timeout-ms))

(defn- close-connection! [^TcpConnection connection]
  (when (.compareAndSet ^AtomicBoolean (:closed connection) false true)
    (try
      (.close ^Socket (:socket connection))
      (catch IOException error
        (report-error! (:on-error connection) connection error)
        (throw error))
      (finally
        (when-let [on-close (:on-close connection)]
          (on-close connection)))))
  nil)

(defn- finish-connection! [connection]
  (try
    (close-connection! connection)
    (catch IOException _)))

(defn- read-frame-with-deadline! [^TcpConnection connection]
  (let [timeout (:frame-timeout-ms connection)]
    (if (zero? timeout)
      (frame/read-frame! (:codec connection) (:input connection))
      (let [state (AtomicInteger. 0)
            timeout-task
            (.schedule ^ScheduledExecutorService frame-deadline-scheduler
                       ^Runnable
                       (reify Runnable
                         (run [_]
                           (when (.compareAndSet state 0 2)
                             (try
                               (.close ^Socket (:socket connection))
                               (catch IOException error
                                 (report-error! (:on-error connection)
                                                connection
                                                error))))))
                       (long timeout)
                       TimeUnit/MILLISECONDS)]
        (try
          (let [message (frame/read-frame! (:codec connection)
                                           (:input connection))]
            (if (.compareAndSet state 0 1)
              message
              (throw (SocketTimeoutException.
                       "Frame read deadline exceeded"))))
          (catch IOException error
            (if (= 2 (.get state))
              (let [timeout-error
                    (SocketTimeoutException. "Frame read deadline exceeded")]
                (.initCause timeout-error error)
                (throw timeout-error))
              (throw error)))
          (finally
            (.cancel timeout-task false)))))))

(defn- receive-loop! [^TcpConnection connection]
  (try
    (loop []
      (when-let [message (read-frame-with-deadline! connection)]
        ((:on-frame connection) connection message)
        (recur)))
    (catch IOException error
      (when-not (.get ^AtomicBoolean (:closed connection))
        (report-error! (:on-error connection) connection error)))
    (catch Exception error
      (when-not (.get ^AtomicBoolean (:closed connection))
        (report-error! (:on-error connection) connection error)))
    (finally
      (finish-connection! connection))))

(defn- start-reader! [connection]
  (Thread/startVirtualThread
    ^Runnable
    (reify Runnable
      (run [_] (receive-loop! connection)))))

(defn send!
  "Encode and send one frame. Concurrent sends on a connection are serialized."
  [^TcpConnection connection message]
  (when (.get ^AtomicBoolean (:closed connection))
    (throw (IOException. "Connection is closed")))
  (try
    (locking (:write-lock connection)
      (when (.get ^AtomicBoolean (:closed connection))
        (throw (IOException. "Connection is closed")))
      (frame/write-frame! (:codec connection)
                          (:output connection)
                          message)
      (.flush ^OutputStream (:output connection)))
    (catch IOException error
      (try
        (close-connection! connection)
        (catch IOException close-error
          (.addSuppressed error close-error)))
      (throw error)))
  nil)

(defn- close-server! [^TcpServer server]
  (when (.compareAndSet ^AtomicBoolean (:closed server) false true)
    (try
      (try
        (.close ^ServerSocket (:socket server))
        (catch IOException error
          (report-error! (:on-error server) nil error)))
      (doseq [connection (.values ^ConcurrentHashMap (:connections server))]
        (finish-connection! connection))
      (finally
        (.shutdownNow ^ExecutorService (:executor server)))))
  nil)

(defn close!
  "Close a TCP connection or listener."
  [resource]
  (cond
    (instance? TcpConnection resource) (close-connection! resource)
    (instance? TcpServer resource) (close-server! resource)
    :else (throw (IllegalArgumentException.
                   "close! expects a net-io.tcp connection or server"))))

(defn- validate-socket-options! [options]
  (let [timeout (get options :read-timeout-ms 0)
        frame-timeout (get options :frame-timeout-ms 0)]
    (when-not (and (integer? timeout) (<= 0 timeout Integer/MAX_VALUE))
      (throw (IllegalArgumentException.
               ":read-timeout-ms must be a non-negative integer")))
    (when-not (and (integer? frame-timeout)
                   (<= 0 frame-timeout Long/MAX_VALUE))
      (throw (IllegalArgumentException.
               ":frame-timeout-ms must be a non-negative integer")))
    (when-not (or (true? (:tcp-no-delay? options))
                  (false? (:tcp-no-delay? options))
                  (not (contains? options :tcp-no-delay?)))
      (throw (IllegalArgumentException. ":tcp-no-delay? must be a boolean")))))

(defn- configure-socket! [^Socket socket options]
  (validate-socket-options! options)
  (.setTcpNoDelay socket (get options :tcp-no-delay? true))
  (.setSoTimeout socket (get options :read-timeout-ms 0))
  socket)

(declare start-server-connection!)

(defn- run-accept-loop! [^TcpServer server]
  (loop []
    (when-not (.get ^AtomicBoolean (:closed server))
      (let [accepted
            (try
              (.accept ^ServerSocket (:socket server))
              (catch SocketException error
                (when-not (.get ^AtomicBoolean (:closed server))
                  (report-error! (:on-error server) nil error)
                  (close-server! server))
                nil)
              (catch IOException error
                (when-not (.get ^AtomicBoolean (:closed server))
                  (report-error! (:on-error server) nil error)
                  (close-server! server))
                nil))]
        (when accepted
          (when-not (.get ^AtomicBoolean (:closed server))
            (start-server-connection! server accepted))
          (recur))))))

(defn- start-server-connection! [^TcpServer server ^Socket socket]
  (if-not (.tryAcquire ^Semaphore (:connection-slots server))
    (do
      (.close socket)
      (report-error! (:on-error server) nil
                     (ex-info "Maximum active TCP connections reached"
                              {:reason :connection-limit})))
    (try
      (configure-socket! socket (:socket-options server))
      (let [connection
            (connection socket
                        (:codec server)
                        (:on-frame server)
                        (:on-error server)
                        (fn [connection]
                          (.remove ^ConcurrentHashMap
                                   (:connections server)
                                   socket)
                          (.release ^Semaphore (:connection-slots server))
                          (when-let [on-close (:on-close server)]
                            (on-close connection)))
                        (get (:socket-options server) :frame-timeout-ms 0))]
        (.put ^ConcurrentHashMap (:connections server) socket connection)
        (try
          (if (.get ^AtomicBoolean (:closed server))
            (finish-connection! connection)
            (.execute ^ExecutorService (:executor server)
                      ^Runnable
                      (reify Runnable
                        (run [_] (receive-loop! connection)))))
          (catch RejectedExecutionException error
            (finish-connection! connection)
            (when-not (.get ^AtomicBoolean (:closed server))
              (report-error! (:on-error server) nil error))))
        connection)
      (catch IOException error
        (.release ^Semaphore (:connection-slots server))
        (.close socket)
        (report-error! (:on-error server) nil error))
      (catch RejectedExecutionException error
        (.release ^Semaphore (:connection-slots server))
        (.close socket)
        (when-not (.get ^AtomicBoolean (:closed server))
          (report-error! (:on-error server) nil error))))))

(defn listen!
  "Start a TCP listener and return a closeable server handle.

  :on-frame is called as (on-frame connection frame) on that connection's
  virtual thread. :on-error is called as (on-error connection error); the
  connection is nil for listener-level errors."
  [{:keys [port bind-address backlog max-connections]
    :or   {backlog         50 
           max-connections 64}
    :as   options}]
  (when-not (and (integer? port) (<= 0 port 65535))
    (throw (IllegalArgumentException. ":port must be between 0 and 65535")))
  (when-not (and (integer? backlog) (<= 1 backlog Integer/MAX_VALUE))
    (throw (IllegalArgumentException.
            ":backlog must be positive and fit in a Java integer")))
  (when-not (and (integer? max-connections)
                 (<= 1 max-connections Integer/MAX_VALUE))
    (throw (IllegalArgumentException.
            ":max-connections must be positive and fit in a Java integer")))
  (validate-socket-options! options)
  (let [codec            (codec! options)
        on-frame         (handler! options :on-frame)
        on-error         (or (optional-handler options :on-error) default-on-error)
        on-close         (optional-handler options :on-close)
        server-socket    (ServerSocket.)
        connections      (ConcurrentHashMap.)
        executor         (Executors/newVirtualThreadPerTaskExecutor)
        connection-slots (Semaphore. max-connections)]
    (try
      (.setReuseAddress server-socket true)
      (let [address (cond
                      (nil? bind-address) (InetSocketAddress. (int port))
                      (instance? InetAddress bind-address)
                      (InetSocketAddress. ^InetAddress bind-address (int port))
                      (string? bind-address)
                      (InetSocketAddress. (InetAddress/getByName bind-address)
                                          (int port))
                      :else
                      (throw (IllegalArgumentException.
                              ":bind-address must be an InetAddress or string")))]
        (.bind server-socket address backlog))
      (let [server (->TcpServer server-socket
                                executor
                                connections
                                (AtomicBoolean. false)
                                codec
                                on-frame
                                on-error
                                on-close
                                connection-slots
                                (select-keys options
                                             [:read-timeout-ms
                                              :frame-timeout-ms
                                              :tcp-no-delay?]))]
        (Thread/startVirtualThread
         ^Runnable
         (reify Runnable
           (run [_] (run-accept-loop! server))))
        server)
      (catch IOException error
        (.close server-socket)
        (.shutdownNow executor)
        (throw error))
      (catch RuntimeException error
        (.close server-socket)
        (.shutdownNow executor)
        (throw error)))))

(defn local-port
  "Return the bound local port (useful when the listener was given port 0)."
  [^TcpServer server]
  (.getLocalPort ^ServerSocket (:socket server)))

(defn connect!
  "Connect to a TCP peer and return a closeable connection handle.

  :on-frame is called as (on-frame connection frame) on a virtual thread."
  [host port options]
  (when-not (string? host)
    (throw (IllegalArgumentException. ":host must be a string")))
  (when-not (and (integer? port) (<= 1 port 65535))
    (throw (IllegalArgumentException. ":port must be between 1 and 65535")))
  (let [codec           (codec! options)
        on-frame        (handler! options :on-frame)
        on-error        (or (optional-handler options :on-error) default-on-error)
        on-close        (optional-handler options :on-close)
        connect-timeout (get options :connect-timeout-ms 10000)]
    (when-not (and (integer? connect-timeout)
                   (<= 0 connect-timeout Integer/MAX_VALUE))
      (throw (IllegalArgumentException.
              ":connect-timeout-ms must be a non-negative integer")))
    (validate-socket-options! options)
    (let [socket (Socket.)]
      (try
        (.connect socket
                  (InetSocketAddress. ^String host (int port))
                  connect-timeout)
        (configure-socket! socket options)
        (let [connection (connection socket
                                     codec
                                     on-frame
                                     on-error
                                     on-close
                                     (get options :frame-timeout-ms 0))]
          (start-reader! connection)
          connection)
        (catch IOException error
          (.close socket)
          (throw error))
        (catch RuntimeException error
          (.close socket)
          (throw error))))))

(comment 
  (require '[net-io.core :as net])

  (def server
    (net/listen! {:port 9000
                  :on-frame (fn [connection message]
                              (net/send! connection message))}))
  
  (def client
    (net/connect! "127.0.0.1" 9000
                  {:on-frame (fn [_ message] 
                               (println "received" (-> message 
                                                       :payload 
                                                       frame/bytes->edn)))}))
  
  (net/send! client (net/frame (frame/edn->bytes {:msg "Hello!"}))) 

  
  (net/close! client)
  (net/close! server)

  client
  server

  ;;
  )