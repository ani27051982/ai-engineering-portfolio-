// Author: Animesh Kumar Dubey

package dedup

import (
	"testing"
	"time"
)

func TestKinds(t *testing.T) {
	if k := NewMemory(time.Minute).Kind(); k != "memory" {
		t.Fatal(k)
	}
	if k := (&Redis{}).Kind(); k != "redis" {
		t.Fatal(k)
	}
}
