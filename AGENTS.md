# Agent context

## Project

`net-io` is a Clojure library targeting Java 25. It reimplements the framing
portion of an older C++ networking design using blocking TCP sockets and Java
virtual threads. Legacy wire compatibility is not a requirement.

## Current framing protocol

- Each frame is `0xDEADBEEF` (4-byte big-endian magic), an unsigned 4-byte
  big-endian payload length, then exactly that many payload bytes.
- The magic appears on every frame. Invalid magic, oversized lengths, and
  truncated frames are errors; the TCP stream is not resynchronized.
- Empty payloads are allowed. The default payload limit is 1 MiB.
- `net-io.frame/Frame` contains only a payload byte array. Application message
  types and schemas belong above this generic framing layer.
- `FrameCodec` defines stream-based `read-frame!` and `write-frame!`;
  `encode-frame` is a convenience function for producing a byte array.
- The framing codec uses `ByteBuffer` with explicit big-endian order.
  `net-io.endian` separately exposes C-style `htons`/`htonl`/`ntohs`/`ntohl`
  helpers. Keep these helpers for possible integration with broader
  legacy-inspired functionality; they are intentionally not used by framing.

## TCP behavior

- `net-io.tcp/listen!` and `connect!` run blocking socket I/O on virtual threads.
- `:on-frame` runs sequentially on that connection's virtual thread, providing
  per-connection backpressure. Concurrent sends on a connection are serialized.
- The default listener limit is 64 active connections. With the default 1 MiB
  frame limit, library-managed in-flight payload buffers are bounded to about
  64 MiB; frames retained by application code are outside that bound.
- `:read-timeout-ms` is a per-blocking-read timeout. `:frame-timeout-ms` is an
  optional absolute deadline for a frame read, including waiting for the first
  byte of the next frame; zero disables it.
- Errors go to `:on-error`, which defaults to `org.clojure/tools.logging`.
  Connections and servers are closeable.

## Scope and compatibility

UDP, registration, service redundancy, and event multiplexing are not
implemented. The `0xDEADBEEF` magic reuses a marker from the old design, but the
new length-prefixed protocol is not wire-compatible with its 52-byte header.
Custom codecs must enforce their own payload limits.

## Validation

- Run tests: `clojure -M:runner`
- Build: `clojure -T:build uberjar`
- CLI smoke check: `clojure -M:net-io`

See `README.md` for the public usage example and options.
