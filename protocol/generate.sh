#!/bin/sh
set -eu
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$ROOT"
export PATH=/home/simooo/.local/bin:/home/simooo/.local/node/bin:$PATH
export GOPROXY=${GOPROXY:-https://goproxy.cn,direct}
export CGO_ENABLED=${CGO_ENABLED:-0}
mkdir -p protocol/gen
go run github.com/oapi-codegen/oapi-codegen/v2/cmd/oapi-codegen@v2.4.1 \
  -config protocol/oapi-codegen.yaml \
  protocol/openapi.yaml
