package egq

import (
	"context"
	"sync"
	"time"
)

// Message delivered to a consumer.
type Message struct {
	ID    ID
	Topic string
	// Ts the message was published.
	Ts   time.Time
	Body []byte
	// Attempts is the number of times the message has been delivered, including this one.
	Attempts uint32
}

type pending struct {
	Message
	delay time.Duration
}

// Option configures a published message.
type Option func(*pending)

// OptionDelay the message isn't delivered until the delay has passed since it was published.
func OptionDelay(d time.Duration) Option {
	return func(p *pending) {
		p.delay = max(d, 0)
	}
}

// pendings are reused to apply options, an option receives a pointer the compiler can't prove
// doesn't escape, so a fresh pending would be allocated by every publish.
var pendings = sync.Pool{New: func() any { return new(pending) }}

func newpending(body []byte, options ...Option) pending {
	p := pendings.Get().(*pending)
	*p = pending{Message: Message{Body: body}}
	for _, opt := range options {
		opt(p)
	}

	v := *p
	// don't retain the body.
	*p = pending{}
	pendings.Put(p)
	return v
}

// Handler processes messages. a message is acknowledged when HandleMessage returns nil,
// otherwise it is delivered again.
type Handler interface {
	HandleMessage(ctx context.Context, m *Message) error
}

// HandlerFunc adapts a function to a Handler.
type HandlerFunc func(ctx context.Context, m *Message) error

func (t HandlerFunc) HandleMessage(ctx context.Context, m *Message) error {
	return t(ctx, m)
}

// Publisher publishes messages to topics.
type Publisher interface {
	Publish(ctx context.Context, topic string, body []byte, options ...Option) error
}

// Consumer subscribes handlers to the channels of topics.
type Consumer interface {
	Connect(ctx context.Context, topic, channel string, handler Handler, options ...ConsumerOption) (*Subscription, error)
}

// Admin manages topics.
type Admin interface {
	Create(ctx context.Context, topic string, options ...TopicOption) error
	Delete(ctx context.Context, topic string) error
	Replace(ctx context.Context, old, topic string, options ...TopicOption) error
}

// ConsumerOption configures a subscription.
type ConsumerOption func(*consumeroptions)

type consumeroptions struct {
	maxInFlight uint32
}

// DefaultMaxInFlight is the number of messages a subscription processes concurrently.
const DefaultMaxInFlight = 1

// ConsumerOptionMaxInFlight the number of unacknowledged messages delivered to the subscription at once,
// they're handled concurrently.
func ConsumerOptionMaxInFlight(n uint32) ConsumerOption {
	return func(o *consumeroptions) {
		o.maxInFlight = max(n, 1)
	}
}

func newconsumeroptions(options ...ConsumerOption) consumeroptions {
	o := consumeroptions{maxInFlight: DefaultMaxInFlight}
	for _, opt := range options {
		opt(&o)
	}

	return o
}
