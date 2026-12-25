package memory

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
)

var receiptTime = time.UnixMilli(1_800_000_000_000).UTC()

// emptyPoll records the receipt of a claim that found no work at at.
func emptyPoll(t testing.TB, b *Backend, id string, at time.Time) {
	t.Helper()
	_, ok, err := b.Claim(context.Background(), backend.Claim{Queues: []string{"q"}, LeaseID: id, Now: at, Deadline: at.Add(time.Minute)})
	if ok || err != nil {
		t.Fatalf("Claim %s: %v %v", id, ok, err)
	}
}

// TestReceiptCleanupOrder records polls out of time order and checks that
// each tick removes the oldest expired receipts up to its limit, and never
// one inside the replay window.
func TestReceiptCleanupOrder(t *testing.T) {
	b := New()
	at := func(offset int) time.Time { return receiptTime.Add(time.Duration(offset) * time.Second) }
	for _, offset := range []int{4, 9, 1, 7, 0, 3, 8, 2, 6, 5} {
		emptyPoll(t, b, fmt.Sprint(offset), at(offset))
	}
	for i, step := range []struct{ cutoff, limit, oldest int }{
		{0, 0, 0},   // nothing is older than the first receipt
		{5, 2, 2},   // a backlog drains oldest first
		{5, 2, 4},   // over successive ticks
		{5, 2, 5},   // and stops at the cutoff, which stays valid
		{3, 2, 5},   // an older cutoff changes nothing
		{10, 0, 10}, // the default limit clears the rest
	} {
		tick := backend.Tick{Now: receiptTime, ReplayBefore: at(step.cutoff), Limit: step.limit}
		if _, err := b.Tick(t.Context(), tick); err != nil {
			t.Fatal(err)
		}
		if len(b.receipts) != 10-step.oldest || len(b.receiptAge) != len(b.receipts) {
			t.Fatalf("tick %d left %d receipts and %d entries, want %d", i, len(b.receipts), len(b.receiptAge), 10-step.oldest)
		}
		for offset := range 10 {
			if _, ok := b.receipts["claim:"+fmt.Sprint(offset)]; ok != (offset >= step.oldest) {
				t.Fatalf("tick %d: receipt %d kept %v, want the oldest to be %d", i, offset, ok, step.oldest)
			}
		}
	}
	// Repeating an operation stores no second receipt or entry.
	for range 3 {
		emptyPoll(t, b, "repeated", at(20))
	}
	if len(b.receipts) != 1 || len(b.receiptAge) != 1 {
		t.Fatalf("a repeated poll left %d receipts and %d entries", len(b.receipts), len(b.receiptAge))
	}
}

// BenchmarkTickUnexpiredReceipts runs maintenance over receipts that all
// remain inside the replay window: the cost must not follow their number.
func BenchmarkTickUnexpiredReceipts(b *testing.B) {
	for _, count := range []int{0, 1_000, 100_000, 1_000_000} {
		b.Run(fmt.Sprintf("receipts=%d", count), func(b *testing.B) {
			store := New()
			for i := range count {
				emptyPoll(b, store, fmt.Sprint(i), receiptTime.Add(time.Duration(i)*time.Millisecond))
			}
			tick := backend.Tick{Now: receiptTime, ReplayBefore: receiptTime}
			b.ReportAllocs()
			for b.Loop() {
				if _, err := store.Tick(b.Context(), tick); err != nil {
					b.Fatal(err)
				}
			}
			if len(store.receipts) != count {
				b.Fatalf("%d receipts left, want %d", len(store.receipts), count)
			}
		})
	}
}
