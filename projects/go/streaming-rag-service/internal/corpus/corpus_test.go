// Tests for parsing and loading corpus documents, including the shipped sample
// corpus.
//
// Author: Animesh Kumar Dubey

package corpus

import (
	"os"
	"strings"
	"testing"
	"testing/fstest"
)

func TestParse(t *testing.T) {
	d, err := Parse("x.md", "---\r\nid: eng-x\r\ntitle: \"Example doc\"\r\ncategory: engineering\r\ntags: a, b ,, c\r\n# a comment\r\n---\r\n\r\n## Section\r\n\r\nBody.\r\n")
	if err != nil {
		t.Fatal(err)
	}
	if d.ID != "eng-x" || d.Title != "Example doc" || d.Metadata["category"] != "engineering" || d.Metadata["tags"] != "a,b,c" {
		t.Fatalf("%+v", d)
	}
	if d.Text != "## Section\n\nBody.\n" || d.Source != "x.md" {
		t.Fatalf("text %q", d.Text)
	}
}

func TestParseErrors(t *testing.T) {
	for name, content := range map[string]string{
		"no front matter": "## Heading\n",
		"unterminated":    "---\nid: x\ntitle: y\n",
		"bad line":        "---\nid x\n---\nbody",
		"missing title":   "---\nid: x\n---\nbody",
	} {
		if _, err := Parse(name, content); err == nil {
			t.Errorf("%s accepted", name)
		}
	}
}

func TestLoad(t *testing.T) {
	fsys := fstest.MapFS{
		"b/two.md":  {Data: []byte("---\nid: two\ntitle: Two\n---\nSecond.")},
		"a/one.md":  {Data: []byte("---\nid: one\ntitle: One\n---\nFirst.")},
		"notes.txt": {Data: []byte("ignored")},
	}
	docs, err := Load(fsys, ".")
	if err != nil || len(docs) != 2 || docs[0].ID != "one" {
		t.Fatalf("%v %v", docs, err)
	}
	fsys["c/dup.md"] = &fstest.MapFile{Data: []byte("---\nid: one\ntitle: Dup\n---\nx")}
	if _, err := Load(fsys, "."); err == nil || !strings.Contains(err.Error(), "duplicate") {
		t.Fatalf("duplicate id: %v", err)
	}
	if _, err := Load(fstest.MapFS{}, "."); err == nil {
		t.Fatal("empty corpus accepted")
	}
}

func TestShippedCorpus(t *testing.T) {
	docs, err := Load(os.DirFS("../../data/corpus"), ".")
	if err != nil {
		t.Fatal(err)
	}
	cats := map[string]int{}
	for _, d := range docs {
		cats[d.Metadata["category"]]++
		if strings.HasPrefix(strings.TrimSpace(d.Text), "# ") {
			t.Errorf("%s: the title belongs in front matter, not an H1", d.ID)
		}
	}
	if len(docs) < 30 || cats["engineering"] == 0 || cats["product"] == 0 || cats["policy"] == 0 {
		t.Fatalf("%d documents, categories %v", len(docs), cats)
	}
}
