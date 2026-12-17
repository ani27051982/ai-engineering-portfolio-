// Author: Animesh Kumar Dubey

// Package corpus loads a directory of markdown documents with a small front
// matter block, the format of the sample corpus in data/corpus:
//
//	---
//	id: eng-deploy-pipeline
//	title: Deployment pipeline
//	category: engineering
//	tags: ci, deploys
//	---
//	Body in markdown...
//
// id and title are required; every other key becomes document metadata.
package corpus

import (
	"bufio"
	"fmt"
	"io/fs"
	"path"
	"slices"
	"strings"
)

// Doc is one loaded document.
type Doc struct {
	ID       string
	Title    string
	Source   string
	Text     string
	Metadata map[string]string
}

// Parse splits front matter from body.
func Parse(name, content string) (Doc, error) {
	d := Doc{Source: name, Metadata: map[string]string{}}
	content = strings.ReplaceAll(content, "\r\n", "\n")
	if !strings.HasPrefix(content, "---\n") {
		return d, fmt.Errorf("%s: missing front matter", name)
	}
	rest := content[len("---\n"):]
	end := strings.Index(rest, "\n---\n")
	if end < 0 {
		return d, fmt.Errorf("%s: unterminated front matter", name)
	}
	sc := bufio.NewScanner(strings.NewReader(rest[:end]))
	line := 0
	for sc.Scan() {
		line++
		raw := strings.TrimSpace(sc.Text())
		if raw == "" || strings.HasPrefix(raw, "#") {
			continue
		}
		k, v, ok := strings.Cut(raw, ":")
		if !ok {
			return d, fmt.Errorf("%s: front matter line %d: expected key: value", name, line)
		}
		k, v = strings.ToLower(strings.TrimSpace(k)), strings.Trim(strings.TrimSpace(v), `"'`)
		switch k {
		case "id":
			d.ID = v
		case "title":
			d.Title = v
		default:
			if k == "tags" {
				parts := strings.Split(v, ",")
				for i := range parts {
					parts[i] = strings.TrimSpace(parts[i])
				}
				v = strings.Join(slices.DeleteFunc(parts, func(s string) bool { return s == "" }), ",")
			}
			d.Metadata[k] = v
		}
	}
	if d.ID == "" || d.Title == "" {
		return d, fmt.Errorf("%s: front matter needs id and title", name)
	}
	d.Text = strings.TrimSpace(rest[end+len("\n---\n"):]) + "\n"
	return d, nil
}

// Load reads every *.md file under dir in fsys, sorted by path. Document ids
// must be unique.
func Load(fsys fs.FS, dir string) ([]Doc, error) {
	var docs []Doc
	seen := map[string]string{}
	err := fs.WalkDir(fsys, dir, func(p string, e fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if e.IsDir() || path.Ext(p) != ".md" {
			return nil
		}
		b, err := fs.ReadFile(fsys, p)
		if err != nil {
			return err
		}
		d, err := Parse(p, string(b))
		if err != nil {
			return err
		}
		if prev, dup := seen[d.ID]; dup {
			return fmt.Errorf("duplicate document id %q in %s and %s", d.ID, prev, p)
		}
		seen[d.ID] = p
		docs = append(docs, d)
		return nil
	})
	if err != nil {
		return nil, err
	}
	if len(docs) == 0 {
		return nil, fmt.Errorf("no markdown documents under %s", dir)
	}
	return docs, nil
}
