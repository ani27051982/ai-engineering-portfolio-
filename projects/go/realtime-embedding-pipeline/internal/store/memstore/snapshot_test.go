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

func TestAnOldSnapshotLosesTheTextOfWhatWasDeleted(t *testing.T) {
	path := filepath.Join(t.TempDir(), "old.json")
	_ = os.WriteFile(path, []byte(`{"rows":{"demo/TCK-000001":{"entity":{"title":"new"},"history":[
		{"version":1,"op":"c","title":"old","summary":"old"},{"version":2,"op":"d","title":"old"},
		{"version":3,"op":"c","title":"new"}]}}}`), 0o644)
	s := New()
	if err := s.Load(path); err != nil {
		t.Fatal(err)
	}
	h, err := s.History(t.Context(), "demo", "TCK-000001", 10)
	if err != nil || len(h) != 3 || h[0].Title != "new" || h[1].Title+h[2].Title+h[2].Summary != "" {
		t.Fatalf("%+v %v", h, err)
	}
}
