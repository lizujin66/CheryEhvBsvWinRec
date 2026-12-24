#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")" && pwd)"
cd "$ROOT"

mkdir -p dist

echo "[1/2] Running Go unit tests..."
go test ./...

echo "[2/2] Cross-compiling Windows x64 standalone exe..."
GOOS=windows GOARCH=amd64 CGO_ENABLED=0 \
  go build -buildvcs=false -trimpath -ldflags="-s -w" \
  -o dist/CheryEhvBsvClient.exe \
  ./cmd/bsv-win-client

ls -lh dist/CheryEhvBsvClient.exe
file dist/CheryEhvBsvClient.exe
