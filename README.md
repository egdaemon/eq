# egq

An embeddable, durable pub/sub queue for Go. A broker stores messages in append-only logs on local
disk and delivers them to consumers in-process or over QUIC, unix sockets or in-memory pipes, using
the same API.

```
go get github.com/egdaemon/eg/egq
```

- **Durable:** messages are written to disk before `Publish` returns, with configurable fsync frequency.
- **At-least-once delivery:** a message is redelivered when its handler fails or doesn't finish in time.
- **Channels:** every channel of a topic receives every message, and consumers of the same channel share its messages.
- **Delayed messages:** a message can be held back until a delay has passed.
- **Transport agnostic:** the protocol runs over any `io.ReadWriteCloser`.
- **Low overhead:** publishing allocates nothing, and bodies are written without copying.

## Usage

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/egdaemon/eg/egq"
	"golang.org/x/sync/errgroup"
)

func main() {
	ctx, done := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer done()

	// the broker stores topics under the directory.
	b, err := egq.New("/var/lib/myapp/queue")
	if err != nil {
		log.Fatalln(err)
	}
	defer b.Close()

	// fsync each bucket's log every 100 messages instead of every message.
	if err := b.Create(ctx, "jobs", egq.TopicOptionSyncEvery(100), egq.TopicOptionInflightTimeout(time.Minute)); err != nil {
		log.Fatalln(err)
	}

	// optionally expose it to other processes.
	l, err := egq.ListenUnix("/run/myapp/queue.sock")
	if err != nil {
		log.Fatalln(err)
	}

	g, ctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		return b.Serve(ctx, l)
	})

	// consume in process until ctx is done, the broker itself is a Consumer.
	g.Go(func() error {
		return b.Connect(ctx, "jobs", "workers", egq.HandlerFunc(func(ctx context.Context, m *egq.Message) error {
			fmt.Printf("job %s attempt %d: %s\n", m.ID, m.Attempts, m.Body)
			return nil // nil acks, an error redelivers after the inflight timeout.
		}), egq.ConsumerOptionMaxInFlight(8))
	})

	// publish over the socket, as another process would.
	g.Go(func() error {
		c := egq.NewUnix("/run/myapp/queue.sock")
		defer c.Close()

		// zero copy, the slice is written directly.
		if err := c.Publish(ctx, "jobs", []byte("resize image 42")); err != nil {
			return err
		}
		if err := c.Publish(ctx, "jobs", []byte("send digest"), egq.OptionDelay(5*time.Second)); err != nil {
			return err
		}

		// from any io.Reader, read into a pooled buffer up to egq.MaxBody bytes.
		f, err := os.Open("/etc/myapp/job.json")
		if err != nil {
			return err
		}
		defer f.Close()
		return c.PublishFrom(ctx, "jobs", f)
	})

	// runs until a signal cancels ctx, or any of them fails.
	if err := g.Wait(); err != nil {
		log.Fatalln(err)
	}
}
```

### Interfaces

`*Broker` and `*Client` implement all four, so code written against them runs in-process or remote.

| Interface | Methods |
|---|---|
| `Publisher` | `Publish(ctx, topic, []byte, ...Option)`: publishes without copying the body. |
| `PublisherFrom` | `PublishFrom(ctx, topic, io.Reader, ...Option)`: reads the body into a pooled buffer. |
| `Consumer` | `Connect(ctx, topic, channel, Handler, ...ConsumerOption)`: blocks until ctx is done. |
| `Admin` | `Create`, `Delete` and `Replace` topics. |

`Connect` returns setup errors (an unknown topic, a rejected subscription) immediately. Otherwise it
delivers messages until its context is done, waits for in-progress handlers and returns nil. If the
subscription fails first, because the topic was deleted or replaced or the session was lost, it
returns that error. A new channel starts from the topic's oldest message, so starting `Connect` in a
goroutine never misses earlier messages.

### Transports

| Transport | Server | Client |
|---|---|---|
| In-memory | (none needed) | `NewMemory(b)` |
| Unix socket | `ListenUnix(path)` | `NewUnix(path)` |
| QUIC | `ListenQUIC(addr, cfg)` | `NewQUIC(addr, cfg)` |
| Any | `NetListener(l)` or a custom `Listener` | `NewClient(dialer)` |

Serve a listener with `b.Serve(ctx, l)`, or a single stream with `b.ServeConn(ctx, conn)`. QUIC
takes a `*quic.Config` from `golang.org/x/net/quic` that carries the TLS configuration.

## Options

| Option | Default | |
|---|---|---|
| `TopicOptionBuckets(n)` | 4 | Logs each window of a topic is spread across. |
| `TopicOptionInflightTimeout(d)` | 30s | How long a delivered message may go unacknowledged before redelivery. |
| `TopicOptionSyncEvery(n)` | 1 | fsync each log every n messages. `SyncNever` leaves writeback to the OS. |
| `OptionDelay(d)` | 0 | Hold a published message back for d. |
| `ConsumerOptionMaxInFlight(n)` | 1 | Unacknowledged messages handled concurrently by a consumer. |
| `BrokerOptionFlush(d)` | 100ms | How often channel positions are written to disk. |

With `TopicOptionSyncEvery(n)` above 1, unsynced messages survive the process crashing but can be
lost if the machine does. Each log syncs independently.

## Design

### Storage

```
{root}/{topic}/topic.pb                              topic options
{root}/{topic}/w/{window hash}/{window ms}.{bucket}.log   message logs
{root}/{topic}/c/{channel}.db                        channel state
```

- **Windows and buckets:** messages are grouped into 15-second windows. Each window is spread across
  the topic's buckets by a hash of the message's timestamp, and each bucket is its own append-only log.
- **Records:** each record is `[len u32][crc32c u32][meta_len u16][meta][body]`. The metadata holds
  the timestamp and delay, and the body is stored raw, so it can be written with `pwritev` and read
  without copying.
- **Recovery:** on startup the logs are scanned, and any torn record at the tail is truncated.
- **Channel state:** each channel stores its read position plus its delayed and in-flight messages as
  a protobuf snapshot. Snapshots are written atomically every `BrokerOptionFlush`, so a crash at worst
  redelivers messages.

### Message IDs

IDs are UUIDv7. The timestamp is the start of the message's window, and the random bits hold the
bucket and the byte offset in its log. An ID therefore addresses its message directly, and IDs sort
in publish order.

### Wire protocol

Frames are `[opcode u8][length u32][payload]`, with opcodes PUB, SUB, MSG, ACK, CREATE, DELETE,
REPLACE, OK and ERR. Topics are identified by a 128-bit xxh3 hash of their name. Options are
protobuf, and bodies of 4 KiB or more are written as a separate buffer rather than copied into the
frame. The `protocol` package can be used on its own.

## Development

egq is a separate module nested in the eg repository, listed in its `go.work`. It doesn't import
anything from eg.

```
GOWORK=off go test -race ./...
GOWORK=off go test -run '^$' -bench . ./...
go generate ./...   # regenerate egqpb, requires protoc and protoc-gen-go
```

The eg workspace is vendored, so egq's dependency versions must match eg's `go.mod`. Run
`go work vendor` from the eg root after changing them.
