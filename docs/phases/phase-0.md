# Phase 0: Foundations

## What was built
- Repository structure matching the architecture specification
- Go module (`github.com/brook`) with `gopkg.in/yaml.v3` as the sole approved dependency
- Scaffolded stub packages across `internal/`, `pkg/`, `cmd/`, `test/`, `bench/`, and `docs/`
- YAML configuration loader in `internal/config` supporting defaults, file parsing, and partial override merging
- Broker binary (`cmd/brook`) supporting `--version`, `--config`, and structured JSON logging via `log/slog`
- CLI tools (`cmd/brookctl`, `cmd/brookbench`) supporting version output
- Makefile providing `build`, `test`, `lint`, `vet`, `fmt`, and `clean` targets
- GitHub Actions CI workflow in `.github/workflows/ci.yml` running builds, vet, format check, and race tests
- Architecture Decision Record `docs/adr/001-yaml-parser.md`

## How to run
- `make build` → generates binaries in `bin/` (`brook`, `brookctl`, `brookbench`)
- `./bin/brook --version` → prints `brook version 0.1.0-dev (phase-0)`
- `./bin/brook` → starts and outputs structured JSON log with default configuration
- `./bin/brook --config path/to/config.yaml` → loads custom configuration
- `make test` → executes `go test -race -count=1 ./...`
- `make lint` → runs `go vet` and format checks

## Test results
```
go test -race -count=1 ./...
?   	github.com/brook/cmd/brook	[no test files]
?   	github.com/brook/cmd/brookbench	[no test files]
?   	github.com/brook/cmd/brookctl	[no test files]
?   	github.com/brook/internal/api	[no test files]
?   	github.com/brook/internal/batch	[no test files]
?   	github.com/brook/internal/broker	[no test files]
ok  	github.com/brook/internal/config	1.478s
?   	github.com/brook/internal/controller	[no test files]
?   	github.com/brook/internal/group	[no test files]
?   	github.com/brook/internal/log	[no test files]
?   	github.com/brook/internal/metrics	[no test files]
?   	github.com/brook/internal/raft	[no test files]
?   	github.com/brook/internal/replication	[no test files]
?   	github.com/brook/internal/server	[no test files]
?   	github.com/brook/internal/wire/kafka	[no test files]
?   	github.com/brook/internal/wire/native	[no test files]
?   	github.com/brook/pkg/client	[no test files]
```

## Known gaps
- No network transport or TCP server loop active (deferred to Phase 2)
- No runtime metrics or pprof endpoints (deferred to Phase 4)
- Config supports file and default loading; environment/flag override cascading to be added as needed

## Open questions
- Confirm defaults for segment size (64 MiB proposed) and fsync mode prior to Phase 1 implementation
