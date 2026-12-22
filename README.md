# net-nats-broker

Zero-dependency NATS Core wire-protocol pub/sub message broker in Go 1.27 implementing `INFO`, `CONNECT`, `PUB`, `SUB`, `UNSUB` (with auto-expire limits), `MSG`, and `PING`/`PONG` over a hierarchical `*` / `>` token subject trie with queue-group load balancing, `echo: false` filtering, and a Go WebAssembly playground.

## System Intention & Functional Specification

`net-nats-broker` implements the NATS Core text wire protocol on TCP port `4222` for low-latency at-most-once cloud-native messaging and request-reply RPC:

- **Complete NATS Core Wire Protocol:** Emits `INFO {...}\r\n` upon connection, parses `CONNECT {...}\r\n` (`verbose`, `echo`, constant-time `auth_token`), processes `PING`/`PONG` keepalives, validates length-framed `PUB <subject> [reply-to] <#bytes>\r\n<payload>\r\n` packets, and delivers `MSG <subject> <sid> [reply-to] <#bytes>\r\n<payload>\r\n` frames.
- **Hierarchical Wildcard Subject Trie:** Indexes dot-delimited subject tokens (`orders.eu.created`) supporting single-token wildcards (`*`, matching any single level) and full tail wildcards (`>`, matching one or more trailing levels).
- **Queue Groups & Auto-Unsubscribe:** Balances messages round-robin across subscribers sharing a queue group name while simultaneously fanning out to regular non-queue subscribers, and enforces `UNSUB <sid> <max_msgs>` automatic subscription pruning.
- **Coalesced Buffered Writer & Slow-Consumer Protection:** Each client runs an asynchronous writer goroutine that batches queued frames into a single `bufio.Writer` syscall flush while dropping excess frames on stalled consumers without blocking publishers.

## Architecture & Data Flow

```text
  NATS Publishers & Subscribers (TCP :4222)
                     |
                     v
 +----------------------------------------------------------+
 |                     net-nats-broker                      |
 |                                                          |
 |  +----------------------+    +------------------------+  |
 |  | Session Parser       |--->| trie.Matcher           |  |
 |  | INFO / CONNECT / PUB |    | - Exact Token Map      |  |
 |  | SUB / UNSUB / PING   |    | - '*' Single Wildcard  |  |
 |  +----------------------+    | - '>' Tail Wildcard    |  |
 |                              +-----------+------------+  |
 |                                          |               |
 |                                          v               |
 |                              +------------------------+  |
 |                              | Fan-Out & Queue Router |  |
 |                              | - Round-Robin QueueGrp |  |
 |                              | - Auto-UNSUB MaxMsgs   |  |
 |                              | - Coalesced OutCh Flush|  |
 |                              +------------------------+  |
 +----------------------------------------------------------+
```

## Module Responsibilities

| Module / File | Responsibility |
| :--- | :--- |
| `cmd/net-nats-broker/main.go` | CLI flags (`-addr`, `-server-id`, `-max-payload`, `-max-conns`, `-auth-token`, `-demo`), JSON structured logging, and graceful drain. |
| `internal/trie/matcher.go` | Subject grammar validator and hierarchical token trie supporting exact tokens, `*` single-token branches, and `>` tail wildcards. |
| `internal/broker/server.go` | TCP accept semaphore, `INFO`/`CONNECT` handshake, `PUB`/`SUB`/`UNSUB`/`PING` command engine, queue-group balancer, and batched client writer loop. |
| `internal/demo/demo.go` | Multi-client `net.Pipe()` pub/sub, wildcard, and queue-group harness powering `make demo` and the Go WASM UI. |
| `cmd/wasm-demo/main.go` | `GOOS=js GOARCH=wasm` bridge exporting interactive NATS subject trie routing to `web/`. |
| `internal/broker/server_test.go` | Trie wildcard boundary tests (`orders` vs. `orders.>`) and live TCP tests for `2:2` queue splitting, `UNSUB <sid> 1`, and `echo: false`. |

## Design Decisions & Trade-offs

- **Token Trie vs. Linear Regex Scanning:** Matching $S$ active subscriptions via regex or linear prefix scans degrades to $O(S)$ per `PUB`. Traversing a hierarchical token trie visits only exact token edges, `*` branches, and attached `>` slices along the subject's token depth $T$.
- **Syscall Write Batching in Client Writer Goroutines:** Under high-rate bursts, flushing the TCP socket after every 60-byte `MSG` frame wastes kernel syscalls. Draining any immediately available `len(sess.outCh)` frames into the `16 KiB` `bufio.Writer` prior to calling `Flush()` coalesces bursts naturally while keeping single-message latency low.
- **Strict `>` Semantics (`>= 1` Trailing Token):** Per NATS specification, subscribing to `orders.>` matches `orders.eu` and `orders.eu.created`, whereas bare `orders` does not match `orders.>`.

## Time & Space Complexity

*Note: Complexity assumes subject depth $T$ tokens, $M$ matching subscriptions ($G$ queue groups), and payload length $B$.*

| Operation | Time Complexity | Space Complexity |
| :--- | :--- | :--- |
| `SUB` / `UNSUB` Trie Mutation | $O(T)$ | $O(T)$ trie path nodes |
| `PUB` Trie Lookup (no `*` branching) | $O(T + M)$ | $O(M)$ match list |
| `PUB` Worst-Case Multi-`*` Branching | $O(2^T + M)$ | $O(M)$ |
| Queue-Group Selection & Frame Enqueue | $O(M + G)$ | $O(B)$ per delivered `MSG` frame |

## Edge Cases Handled

- **Wildcard Rejection in `PUB` Subjects:** Rejects `PUB orders.*` or `PUB orders.>` with `-ERR` while permitting wildcards exclusively in `SUB` patterns.
- **Non-Terminal `>` Wildcard Rejection:** Rejects malformed patterns such as `orders.>.created` where `>` is not the final token.
- **Self-Echo Suppression (`"echo": false`):** Filters out matching subscriptions belonging to the publishing client ID when `CONNECT` disables echo.
- **Oversized Payload Guard:** Enforces `max_payload` prior to allocating the payload buffer and closes violating connections with `-ERR 'Maximum Payload Violation'`.

## Usage & Verification Commands

```bash
# Run formatting check, static analysis, and race-detector test suite
make lint
make test

# Run self-contained local CLI NATS wildcard & queue-group walkthrough
make demo

# Build standalone binary and static GitHub Pages WASM playground (./dist)
make build
make build-pages

# Start NATS Core broker on port 4222
./bin/net-nats-broker -addr :4222 -max-payload 1048576
```

## Key Engineering Learnings

- **Subscription Barrier Synchronization in Tests & Clients:** Because NATS `SUB` with `verbose: false` emits no `+OK` acknowledgement, pipelining `PING\r\n` immediately after `SUB` and awaiting `PONG\r\n` confirms the broker has indexed the subscription in the trie before a test publisher fires.
- **Payload CRLF Framing Validation:** Reading `nBytes + 2` via `io.ReadFull` and verifying trailing `\r\n` bytes catches off-by-one `PUB` byte counts immediately before misaligned payload tails can be misinterpreted as subsequent protocol commands.
