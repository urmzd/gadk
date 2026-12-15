package bus

import "testing"

// A publish wakes the readers of its tenant and no one else.
func TestPgHubWakesOnlyTheTenantsReaders(t *testing.T) {
	h := &pgHub{count: 1}
	a1, _ := h.subscribe("acme")
	a2, _ := h.subscribe("acme")
	b, _ := h.subscribe("globex")

	h.wake("acme")

	if len(a1) != 1 || len(a2) != 1 {
		t.Fatalf("acme readers woken = %d, %d; want both", len(a1), len(a2))
	}
	if len(b) != 0 {
		t.Fatal("a publish to acme woke a globex reader")
	}
}

// A (re)connect wakes everyone: a notification may have been missed while
// no connection listened.
func TestPgHubWakeAllWakesEveryReader(t *testing.T) {
	h := &pgHub{count: 1}
	a, _ := h.subscribe("acme")
	b, _ := h.subscribe("globex")

	h.wakeAll()

	if len(a) != 1 || len(b) != 1 {
		t.Fatalf("woken = %d, %d; want both", len(a), len(b))
	}
}

// The listening connection follows the tenants read: a tenant's first
// reader and its last one each ask it to listen again, and other readers
// do not.
func TestPgHubAsksToRelistenOnlyWhenTheTenantsChange(t *testing.T) {
	h := &pgHub{count: 1}
	_, unA := h.subscribe("acme")
	if len(h.changed) != 1 {
		t.Fatal("a tenant's first reader did not ask to listen again")
	}
	<-h.changed
	_, unA2 := h.subscribe("acme")
	if len(h.changed) != 0 {
		t.Fatal("a second reader of a tenant already listened to asked to listen again")
	}
	unA2()
	if len(h.changed) != 0 {
		t.Fatal("a reader leaving a tenant others still read asked to listen again")
	}
	unA()
	if len(h.changed) != 1 {
		t.Fatal("a tenant's last reader leaving did not ask to listen again")
	}
	if got := h.tenants(); len(got) != 0 {
		t.Fatalf("tenants read = %v, want none", got)
	}
}

func TestPgHubUnsubscribeStopsListening(t *testing.T) {
	h := &pgHub{}
	stopped := false
	h.cancel = func() { stopped = true }
	h.count = 1
	_, un := h.subscribe("acme")
	h.count--
	un()
	un() // idempotent
	if h.count != 0 || len(h.subs) != 0 || !stopped {
		t.Fatalf("count=%d subs=%d stopped=%v", h.count, len(h.subs), stopped)
	}
}
