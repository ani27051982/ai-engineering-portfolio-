// Tests that the in-memory dedup window forgets event ids after it expires.
//
// Author: Animesh Kumar Dubey

package dedup

import (
	"context"
	"testing"
	"time"
)

func TestMemoryWindowExpires(t *testing.T) {
	now := time.Unix(0, 0)
	m := NewMemory(time.Minute)
	m.Now = func() time.Time { return now }
	ctx := context.Background()
	_ = m.Mark(ctx, "ev-1")
	if seen, _ := m.Seen(ctx, "ev-1"); !seen {
		t.Fatal("not seen")
	}
	now = now.Add(2 * time.Minute)
	if seen, _ := m.Seen(ctx, "ev-1"); seen {
		t.Fatal("seen after the window")
	}
	ids := make([]string, 1024)
	for i := range ids {
		ids[i] = time.Duration(i).String()
	}
	_ = m.Mark(ctx, ids...)
	if m.Len() != 1024 {
		t.Fatalf("expired id not swept: %d", m.Len())
	}
}
