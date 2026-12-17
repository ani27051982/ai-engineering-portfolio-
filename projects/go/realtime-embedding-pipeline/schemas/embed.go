// Author: Animesh Kumar Dubey

// Package schemas embeds the JSON Schemas (draft 2020-12) of every Kafka
// message value and of the structured output the language models must return.
// Files are named <type>.v<version>.json.
package schemas

import "embed"

// FS holds the schema files.
//
//go:embed *.json
var FS embed.FS
