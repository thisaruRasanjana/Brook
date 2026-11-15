# ADR 001: YAML Parser

## Status
Accepted

## Context
Brook needs a configuration file format. YAML is human-readable and widely used for server configuration.

## Decision
Use `gopkg.in/yaml.v3` for YAML parsing.

## Rationale
- Mature, widely used, and well-tested in the Go ecosystem.
- The standard library only provides `encoding/json`, which is less ergonomic and readable for human-edited configuration files (no comments, strict syntax).
- `gopkg.in/yaml.v3` is a single direct dependency with no additional transitive dependencies.

## Consequences
- One external dependency added to `go.mod`.
