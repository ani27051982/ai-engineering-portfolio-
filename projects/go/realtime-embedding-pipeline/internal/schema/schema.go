// Author: Animesh Kumar Dubey

// Package schema validates Kafka message values and model output against the
// JSON Schemas embedded from the schemas directory.
package schema

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"golang.org/x/text/language"
	"golang.org/x/text/message"
	"io/fs"
	"sort"
	"strings"

	"github.com/santhosh-tekuri/jsonschema/v6"

	"github.com/ani27051982/ai-engineering-portfolio-/projects/go/realtime-embedding-pipeline/schemas"
)

// Schema names (file names without .v<n>.json).
const (
	CDCEvent     = "cdc.event"
	IndexUpdated = "index.updated"
	Enrichment   = "enrichment"
	Suggestion   = "suggestion"
)

// Validator holds the compiled schemas.
type Validator struct {
	schemas map[string]*jsonschema.Schema // "<name>.v<n>"
}

// ErrUnknownSchema is returned for a name and version without a schema file.
var ErrUnknownSchema = errors.New("no schema for this message type and version")

// New compiles every schema in schemas.FS.
func New() (*Validator, error) {
	v := &Validator{schemas: map[string]*jsonschema.Schema{}}
	names, err := fs.Glob(schemas.FS, "*.json")
	if err != nil {
		return nil, err
	}
	c := jsonschema.NewCompiler()
	c.AssertFormat()
	for _, name := range names {
		data, err := fs.ReadFile(schemas.FS, name)
		if err != nil {
			return nil, err
		}
		doc, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", name, err)
		}
		if err := c.AddResource(name, doc); err != nil {
			return nil, fmt.Errorf("schema %s: %w", name, err)
		}
		sch, err := c.Compile(name)
		if err != nil {
			return nil, fmt.Errorf("schema %s: %w", name, err)
		}
		v.schemas[strings.TrimSuffix(name, ".json")] = sch
	}
	return v, nil
}

// MustNew is New for tests and process start-up, where a broken embedded schema is a bug.
func MustNew() *Validator {
	v, err := New()
	if err != nil {
		panic(err)
	}
	return v
}

// Names lists the loaded schemas ("cdc.event.v1", ...).
func (v *Validator) Names() []string {
	out := make([]string, 0, len(v.schemas))
	for k := range v.schemas {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

// Validate checks data against the schema of name at version ("1").
func (v *Validator) Validate(name, version string, data []byte) error {
	sch := v.schemas[name+".v"+version]
	if sch == nil {
		return fmt.Errorf("%w: %s v%s", ErrUnknownSchema, name, version)
	}
	inst, err := jsonschema.UnmarshalJSON(bytes.NewReader(data))
	if err != nil {
		return fmt.Errorf("not JSON: %w", err)
	}
	if err := sch.Validate(inst); err != nil {
		return fmt.Errorf("%s v%s: %s", name, version, flatten(err))
	}
	return nil
}

// Encode marshals value and validates it against name v1: an invalid outgoing
// message is a bug and is never sent.
func (v *Validator) Encode(name string, value any) ([]byte, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	if err := v.Validate(name, "1", data); err != nil {
		return nil, fmt.Errorf("outgoing %s is invalid: %w", name, err)
	}
	return data, nil
}

// printer renders validation messages (jsonschema needs a message printer).
var printer = message.NewPrinter(language.English)

// flatten turns a jsonschema error tree into one line (the deepest causes).
func flatten(err error) string {
	var ve *jsonschema.ValidationError
	if !errors.As(err, &ve) {
		return err.Error()
	}
	var leaves []string
	var walk func(e *jsonschema.ValidationError)
	walk = func(e *jsonschema.ValidationError) {
		if len(e.Causes) == 0 {
			loc := "/" + strings.Join(e.InstanceLocation, "/")
			leaves = append(leaves, loc+": "+e.ErrorKind.LocalizedString(printer))
			return
		}
		for _, c := range e.Causes {
			walk(c)
		}
	}
	walk(ve)
	if len(leaves) > 4 {
		leaves = append(leaves[:4], fmt.Sprintf("and %d more", len(leaves)-4))
	}
	return strings.Join(leaves, "; ")
}
