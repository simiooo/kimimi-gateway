export PATH := /home/simooo/.local/bin:/home/simooo/.local/node/bin:$(PATH)
export TMPDIR := /mnt/game/kimi-build/tmp
export GOCACHE := /mnt/game/kimi-build/gocache
export GOMODCACHE := /mnt/game/kimi-build/gomodcache
export GOPROXY := https://goproxy.cn,direct
export NPM_CONFIG_REGISTRY := https://registry.npmmirror.com
export CGO_ENABLED := 0

.PHONY: build test test-race vet tidy run clean

build:
	go build -trimpath -o bin/kimimi-gateway ./cmd/kimi-gateway

test:
	go test -count=1 ./...

test-race:
	CGO_ENABLED=1 go test -race -count=1 ./...

vet:
	go vet ./...

tidy:
	go mod tidy

clean:
	rm -rf bin
