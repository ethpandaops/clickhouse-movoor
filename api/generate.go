// Package api contains the OpenAPI specification and the ogen-generated
// server. openapi.yaml is the source of truth for both the Go server (rest/)
// and the typed web client (web/src/api via pnpm --dir web generate:api).
package api

//go:generate go tool ogen -config ogen.yml -target rest -package rest -clean openapi.yaml
