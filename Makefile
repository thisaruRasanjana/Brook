VERSION    ?= 0.1.0-dev
BUILD_TIME = $(shell date -u '+%Y-%m-%dT%H:%M:%SZ')
LDFLAGS    = -ldflags "-X 'main.version=$(VERSION)' -X 'main.buildTime=$(BUILD_TIME)'"

.PHONY: all build release docker-build test lint vet fmt clean

all: build

build:
	go build $(LDFLAGS) -o bin/brook ./cmd/brook
	go build $(LDFLAGS) -o bin/brookctl ./cmd/brookctl
	go build $(LDFLAGS) -o bin/brookbench ./cmd/brookbench

release:
	CGO_ENABLED=0 go build -trimpath $(LDFLAGS) -o bin/brook ./cmd/brook
	CGO_ENABLED=0 go build -trimpath $(LDFLAGS) -o bin/brookctl ./cmd/brookctl
	CGO_ENABLED=0 go build -trimpath $(LDFLAGS) -o bin/brookbench ./cmd/brookbench

docker-build:
	docker build --build-arg VERSION=$(VERSION) --build-arg BUILD_TIME=$(BUILD_TIME) -t brook:$(VERSION) .

test:
	go test -race -count=1 ./...

lint: vet
	@test -z "$$(gofmt -l . | grep -v vendor)" || (echo "Unformatted files found:" && gofmt -l . | grep -v vendor && exit 1)

vet:
	go vet ./...

fmt:
	gofmt -w .

clean:
	rm -rf bin/
