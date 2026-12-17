// Author: Animesh Kumar Dubey

// Package schemas embeds the JSON Schema (draft 2020-12) of every Kafka message
// value. Files are named <event type>.v<version>.json.
package schemas

import "embed"

// FS holds the schema files.
//
//go:embed *.json
var FS embed.FS
