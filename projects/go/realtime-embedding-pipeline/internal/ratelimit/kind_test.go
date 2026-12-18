// Author: Animesh Kumar Dubey

package ratelimit

import "testing"

func TestKinds(t *testing.T) {
	if k := NewMemory(1, 1).Kind(); k != "memory" {
		t.Fatal(k)
	}
	if k := (&Redis{}).Kind(); k != "redis" {
		t.Fatal(k)
	}
}
