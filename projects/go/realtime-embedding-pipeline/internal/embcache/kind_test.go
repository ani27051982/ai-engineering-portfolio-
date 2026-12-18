// Author: Animesh Kumar Dubey

package embcache

import "testing"

func TestKinds(t *testing.T) {
	if k := NewMemory(1).Kind(); k != "memory" {
		t.Fatal(k)
	}
	if k := (&Redis{}).Kind(); k != "redis" {
		t.Fatal(k)
	}
}
