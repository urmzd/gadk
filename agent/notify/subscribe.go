package notify

import (
	"context"
	"errors"
	"sync"

	"github.com/urmzd/humagen-sdk/agent/types"
)

// SubscribeAll subscribes to every channel on n and merges their
// notifications into one stream; each keeps its Channel. A reader uses it to
// also hear a channel's former name while processes of an older release
// still publish there.
//
// The stream closes when every subscription has closed, ctx ends, or cancel
// is called. cancel stops every subscription and is safe to call more than
// once. One channel is a plain Subscribe.
func SubscribeAll(ctx context.Context, n types.Notifier, channels ...string) (<-chan types.Notification, func(), error) {
	switch len(channels) {
	case 0:
		return nil, nil, errors.New("notify: subscribe needs a channel")
	case 1:
		return n.Subscribe(ctx, channels[0])
	}
	ctx, stop := context.WithCancel(ctx)
	cancels := make([]func(), 0, len(channels))
	ins := make([]<-chan types.Notification, 0, len(channels))
	cancelAll := func() {
		stop()
		for _, c := range cancels {
			c()
		}
	}
	for _, c := range channels {
		ch, cancel, err := n.Subscribe(ctx, c)
		if err != nil {
			cancelAll()
			return nil, nil, err
		}
		cancels = append(cancels, cancel)
		ins = append(ins, ch)
	}
	out := make(chan types.Notification)
	var wg sync.WaitGroup
	for _, in := range ins {
		wg.Go(func() {
			for msg := range in {
				select {
				case out <- msg:
				case <-ctx.Done():
					return
				}
			}
		})
	}
	go func() {
		wg.Wait()
		close(out)
	}()
	var once sync.Once
	return out, func() { once.Do(cancelAll) }, nil
}
