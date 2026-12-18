// Author: Animesh Kumar Dubey

package memstore

import (
	"os"
	"path/filepath"
	"testing"
)

func TestSnapshotErrors(t *testing.T) {
	dir := t.TempDir()
	s := New()
	defer s.Close()
	if err := s.Save(filepath.Join(dir, "missing", "index.json")); err == nil {
		t.Fatal("save into a missing directory")
	}
	if err := s.Load(filepath.Join(dir, "none.json")); err != nil {
		t.Fatalf("a missing snapshot is an empty store: %v", err)
	}
	if err := s.Load(dir); err == nil {
		t.Fatal("load a directory")
	}
	bad := filepath.Join(dir, "bad.json")
	_ = os.WriteFile(bad, []byte("[1,2"), 0o644)
	if err := s.Load(bad); err == nil {
		t.Fatal("load broken JSON")
	}
	empty := filepath.Join(dir, "empty.json")
	_ = os.WriteFile(empty, []byte(`{"embedder":"x"}`), 0o644)
	if err := s.Load(empty); err != nil {
		t.Fatal(err)
	}
	if st, err := s.Stats(t.Context(), "demo"); err != nil || st.Tickets != 0 {
		t.Fatalf("%v %+v", err, st)
	}
}
