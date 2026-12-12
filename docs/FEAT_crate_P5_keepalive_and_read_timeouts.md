# TCP keepalive and a timeout for partly received frames

TL;DR: a peer that disappears without closing its connection (cable pulled,
host crashed) is never noticed while the connection is idle, and a peer that
sends a frame header and then trickles the payload holds a connection and
its buffer indefinitely. `write_timeout` covers neither.

- An idle read timeout is the wrong fix: Seastar clients keep connections
  idle on purpose. Set TCP keepalive on accepted and connected sockets (a
  builder setting; needs `socket2`, or `TcpStream::set_keepalive` once it
  stabilises in tokio).
- A deadline for one whole frame, started once its first byte arrives,
  handles slowloris. Put it in `RawRequests` (server) and `RawReceiver`
  (client).
