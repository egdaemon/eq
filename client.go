package egq

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"time"

	"github.com/egdaemon/eg/egq/egqpb"
	"github.com/egdaemon/eg/egq/protocol"
)

// Client of a broker over any transport, see NewMemory, NewUnix and NewQUIC.
type Client struct {
	dialer Dialer

	// mu serializes requests over the control session.
	mu   sync.Mutex
	conn io.ReadWriteCloser
	r    *protocol.Reader
}

var (
	_ Publisher = (*Client)(nil)
	_ Consumer  = (*Client)(nil)
	_ Admin     = (*Client)(nil)
	_ Publisher = (*Broker)(nil)
	_ Consumer  = (*Broker)(nil)
	_ Admin     = (*Broker)(nil)
)

// NewClient of the broker reached through the dialer.
func NewClient(d Dialer) *Client {
	return &Client{dialer: d}
}

// roundtrip sends the request over the control session and waits for the response. the session
// is discarded when the stream fails, the next request dials a new one.
func (t *Client) roundtrip(ctx context.Context, f protocol.Frame) (*protocol.OK, error) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.conn == nil {
		conn, err := t.dialer.Dial(ctx)
		if err != nil {
			return nil, err
		}
		t.conn, t.r = conn, protocol.NewReader(conn)
	}

	conn := t.conn
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	resp, err := exchange(conn, t.r, f)
	if !stop() || err != nil {
		conn.Close()
		t.conn, t.r = nil, nil
		if cause := context.Cause(ctx); cause != nil {
			return nil, cause
		}
		return nil, err
	}

	return response(resp)
}

func exchange(w io.Writer, r *protocol.Reader, f protocol.Frame) (protocol.Frame, error) {
	if err := protocol.Write(w, f); err != nil {
		return nil, err
	}

	return r.Read()
}

func response(f protocol.Frame) (*protocol.OK, error) {
	switch f := f.(type) {
	case *protocol.OK:
		return f, nil
	case *protocol.Err:
		return nil, fromframe(f)
	default:
		return nil, fmt.Errorf("%w: unexpected %s frame in response", ErrInvalid, f.Opcode())
	}
}

// Publish the message to the topic. it is durable once Publish returns.
func (t *Client) Publish(ctx context.Context, topic string, body []byte, options ...Option) error {
	_, err := t.publish(ctx, topic, body, options...)
	return err
}

func (t *Client) publish(ctx context.Context, topic string, body []byte, options ...Option) (ID, error) {
	p := newpending(body, options...)
	resp, err := t.roundtrip(ctx, &protocol.Pub{
		Topic:   TopicID(topic),
		Options: marshal(&egqpb.PublishOptions{DelayNs: int64(p.delay)}),
		Body:    body,
	})
	if err != nil {
		return ID{}, err
	}

	return IDFromBytes(resp.Payload), nil
}

// Create the topic, see Broker.Create.
func (t *Client) Create(ctx context.Context, topic string, options ...TopicOption) error {
	_, err := t.roundtrip(ctx, &protocol.Create{Topic: topic, Options: marshal(topicoptions(options...))})
	return err
}

// Delete the topic, see Broker.Delete.
func (t *Client) Delete(ctx context.Context, topic string) error {
	_, err := t.roundtrip(ctx, &protocol.Delete{Topic: topic})
	return err
}

// Replace the topic, see Broker.Replace.
func (t *Client) Replace(ctx context.Context, old, topic string, options ...TopicOption) error {
	_, err := t.roundtrip(ctx, &protocol.Replace{Old: old, New: topic, Options: marshal(topicoptions(options...))})
	return err
}

// Connect the handler to the channel of the topic over a dedicated session, see Broker.Connect.
// the subscription ends when the session fails; Err reports why.
func (t *Client) Connect(ctx context.Context, topic, channel string, handler Handler, options ...ConsumerOption) (*Subscription, error) {
	o := newconsumeroptions(options...)

	conn, err := t.dialer.Dial(ctx)
	if err != nil {
		return nil, err
	}

	r := protocol.NewReader(conn)
	stop := context.AfterFunc(ctx, func() { conn.Close() })
	resp, err := exchange(conn, r, &protocol.Sub{
		Pattern: TopicID(topic),
		Options: marshal(&egqpb.SubscribeOptions{Channel: channel, MaxInFlight: o.maxInFlight}),
	})
	if !stop() {
		conn.Close()
		return nil, context.Cause(ctx)
	}
	if err == nil {
		_, err = response(resp)
	}
	if err != nil {
		conn.Close()
		return nil, err
	}

	return subscribe(ctx, func(ctx context.Context) error {
		return receive(ctx, conn, r, topic, handler, o.maxInFlight)
	}), nil
}

// receive messages from the subscribed session and handle them, acknowledging the ones that succeed.
func receive(ctx context.Context, conn io.ReadWriteCloser, r *protocol.Reader, topic string, handler Handler, max uint32) error {
	var once sync.Once
	closeconn := func() { once.Do(func() { conn.Close() }) }
	defer closeconn()
	stop := context.AfterFunc(ctx, closeconn)
	defer stop()

	var (
		wg  sync.WaitGroup
		wmu sync.Mutex
	)
	defer wg.Wait()

	slots := make(chan struct{}, max)
	for {
		f, err := r.Read()
		if ctx.Err() != nil {
			return nil
		}
		if errors.Is(err, io.EOF) {
			return io.ErrUnexpectedEOF
		}
		if err != nil {
			return err
		}

		switch f := f.(type) {
		case *protocol.Msg:
			d, err := unmarshal[egqpb.Delivery](f.Options)
			if err != nil {
				return err
			}

			m := &Message{
				ID:       ID(f.ID),
				Topic:    topic,
				Ts:       time.Unix(0, d.TsNs).UTC(),
				Body:     f.Body,
				Attempts: d.Attempts,
			}

			select {
			case slots <- struct{}{}:
			case <-ctx.Done():
				return nil
			}

			wg.Go(func() {
				defer func() { <-slots }()
				if err := handler.HandleMessage(ctx, m); err != nil {
					return
				}

				wmu.Lock()
				defer wmu.Unlock()
				// a failed ack is redelivered after the inflight timeout.
				_ = protocol.Write(conn, &protocol.Ack{ID: m.ID})
			})
		case *protocol.Err:
			return fromframe(f)
		default:
			return fmt.Errorf("%w: unexpected %s frame on subscription", ErrInvalid, f.Opcode())
		}
	}
}

// Close the client's control session, subscriptions are closed independently.
func (t *Client) Close() error {
	t.mu.Lock()
	defer t.mu.Unlock()

	var errs []error
	if t.conn != nil {
		errs = append(errs, t.conn.Close())
		t.conn, t.r = nil, nil
	}

	if c, ok := t.dialer.(io.Closer); ok {
		errs = append(errs, c.Close())
	}

	return errors.Join(errs...)
}
