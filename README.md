# net-io


A TCP framing library for Java 25+ based on blocking sockets and virtual threads. It provides primitives for sending and receiving bytes over a socket.

## Usage

```clojure
(require '[net-io.core :as net])

(def server
  (net/listen! {:port 9000
                :on-frame (fn [connection message]
                            (net/send! connection message))}))

(def client
  (net/connect! "127.0.0.1" 9000
                {:on-frame (fn [_ message]
                             (println "received" message))}))

(net/send! client (net/frame (byte-array [1 2 3])))

;; Close handles when they are no longer needed.
(net/close! client)
(net/close! server)
```
Note: The fundamental unit of transport is a frame. The frame is an arbitrary sequence of bytes with a specified length. This library does not assume anything regarding the encoding/format of a frame's payload,
it's just bytes. There are a couple of convience functions to deal with EDN payloads:
frame/edn->bytes and frame/bytes->edn

`listen!` and `connect!` require an `:on-frame` callback. It runs on that
connection's virtual thread, so a slow callback back-pressures that connection.
Optional `:on-error` receives `(connection error)`; the connection is `nil` for
listener-level errors. By default, errors are reported through
`org.clojure/tools.logging`. Optional
`:on-close` receives the closed connection.

Listener options include `:bind-address`, `:backlog`, and `:max-connections`
(default 64). Client options include `:connect-timeout-ms` (default 10000).
Both accept `:read-timeout-ms` (default 0, timeout per blocking read),
`:frame-timeout-ms` (default 0, no total frame-read deadline), `:tcp-no-delay?`
(default true), and `:codec`.

## Default frame format

Each frame contains the 4-byte magic value `0xDEADBEEF`, a 4-byte unsigned
big-endian payload length, and exactly that many payload bytes. Empty payloads
are allowed. The magic is checked on every frame to detect an unexpected or
corrupted stream; invalid magic closes the connection. The codec rejects
lengths over its configured maximum before allocating the payload, treats EOF
between frames as a clean close, and rejects truncated frames. It does not
attempt to resynchronize a malformed TCP stream.

The default maximum payload is 1 MiB. With the default 64 server connections,
this bounds payload buffers currently being read or handled by the library to
about 64 MiB; it does not include frames retained by application code. Configure
the codec and connection limit together:

```clojure
(require '[net-io.frame :as frame])

(def codec (frame/length-prefixed-codec
             {:max-frame-bytes (* 2 1024 1024)}))
(def server
  (net/listen! {:port 9000
                :max-connections 32
                :codec codec
                :on-frame (fn [_ message] (println message))}))
```

`:frame-timeout-ms` sets an absolute deadline for each frame read, including
waiting for the first byte of the next frame. On expiry, that connection is
closed and the timeout is delivered to `:on-error`. It is opt-in so idle
connections can remain open indefinitely by default.

The default codec uses `ByteBuffer`'s explicit big-endian order. The standalone
`net-io.endian` namespace also provides C-style `htons`, `htonl`, `ntohs`, and
`ntohl` helpers. Applications can implement `net-io.frame/FrameCodec` for other
framing protocols; custom codecs are responsible for enforcing their own
payload limits.

## Tests

Run the test suite with:

```sh
clojure -M:runner
```
