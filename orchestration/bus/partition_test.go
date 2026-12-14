package bus_test

import (
	"testing"

	"github.com/urmzd/humagen-sdk/orchestration/bus"
	"github.com/urmzd/humagen-sdk/orchestration/event"
)

// An event's part must never change between releases: a group split into
// parts keeps one cursor per part, and a moved event would be read by a part
// that already passed it, or by none. These values are fixed by the first
// 8 bytes of the key's SHA-256.
func TestPartitionOfIsStable(t *testing.T) {
	for _, c := range []struct {
		run, channel string
		parts, want  int
	}{
		{"run_1", "slack://T01/C02", 2, 1},
		{"run_1", "slack://T01/C02", 7, 5},
		{"run_1", "slack://T01/C02", 16, 7},
		{"run_1", "slack://T01/C02", 256, 87},
		{"", "slack://T01/C02", 7, 0},
		{"", "slack://T01/C02", 256, 131},
		{"run_42", "github://org/repo", 2, 0},
		{"run_42", "github://org/repo", 16, 6},
		{"run_42", "", 256, 198},
		{"run_42", "", 1, 0},
		{"run_42", "", 0, 0},
	} {
		e := event.Envelope{Run: c.run, Channel: c.channel}
		if got := bus.PartitionOf(e, c.parts); got != c.want {
			t.Errorf("PartitionOf(run %q, channel %q, %d) = %d, want %d", c.run, c.channel, c.parts, got, c.want)
		}
	}
}

// Without parts a subscription accepts what it did before parts existed.
func TestAcceptsChecksThePartOnlyWhenSplit(t *testing.T) {
	e := runEvent("run_1", 1)
	whole := all
	if !whole.Accepts(e) {
		t.Fatal("a whole subscription refused an event it matches")
	}
	mine, other := all, all
	mine.Partitions, mine.Partition = 2, bus.PartitionOf(e, 2)
	other.Partitions, other.Partition = 2, 1-bus.PartitionOf(e, 2)
	if !mine.Accepts(e) || other.Accepts(e) {
		t.Fatalf("part %d accepted = %v, part %d accepted = %v; want only the event's own part",
			mine.Partition, mine.Accepts(e), other.Partition, other.Accepts(e))
	}
}
