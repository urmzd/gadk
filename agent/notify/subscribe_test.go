package notify

import (
	"context"
	"slices"
	"testing"
)

func TestSubscribeAllMergesChannels(t *testing.T) {
	ctx := context.Background()
	m := NewMemory(0)
	ch, cancel, err := SubscribeAll(ctx, m, "current.x", "former.x")
	if err != nil {
		t.Fatal(err)
	}
	if err := m.Publish(ctx, "former.x", []byte("old")); err != nil {
		t.Fatal(err)
	}
	if err := m.Publish(ctx, "current.x", []byte("new")); err != nil {
		t.Fatal(err)
	}
	if err := m.Publish(ctx, "other", []byte("ignored")); err != nil {
		t.Fatal(err)
	}
	var got []string
	for range 2 {
		n := recv(t, ch)
		got = append(got, n.Channel+"="+string(n.Payload))
	}
	slices.Sort(got)
	if want := []string{"current.x=new", "former.x=old"}; !slices.Equal(got, want) {
		t.Fatalf("notifications = %v, want %v", got, want)
	}
	cancel()
	cancel()
	closed(t, ch)
	if m.hub.Subscribed("current.x") || m.hub.Subscribed("former.x") {
		t.Fatal("cancel left a subscription")
	}
}

func TestSubscribeAllClosesWithContext(t *testing.T) {
	ctx, cancelCtx := context.WithCancel(context.Background())
	ch, cancel, err := SubscribeAll(ctx, NewMemory(0), "a", "b")
	if err != nil {
		t.Fatal(err)
	}
	defer cancel()
	cancelCtx()
	closed(t, ch)
}

func TestSubscribeAllNeedsAValidChannel(t *testing.T) {
	m := NewMemory(0)
	if _, _, err := SubscribeAll(context.Background(), m); err == nil {
		t.Fatal("no channel was accepted")
	}
	if _, _, err := SubscribeAll(context.Background(), m, "a", ""); err == nil {
		t.Fatal("an invalid channel was accepted")
	}
	if m.hub.Subscribed("a") {
		t.Fatal("a failed subscribe left a subscription")
	}
}
