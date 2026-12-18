#!/usr/bin/env bash
# Test, build all six static binaries, build the image and save it as a tar
# for import into the k3s nodes. Run from WSL with Rancher Desktop running.
set -euo pipefail
cd "$(dirname "$0")/.."
TAG=${TAG:-hunt:0.2.0}

go vet ./... && go test ./...
rm -rf bin && mkdir bin
for cmd in mock-tip mock-edr fetcher worker aggregator queue-collector; do
  CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=vendor -trimpath -ldflags='-s -w' -o "bin/$cmd" "./cmd/$cmd"
done
docker build -t "$TAG" .
docker save "$TAG" -o hunt-0.2.0.tar
ls -lh hunt-0.2.0.tar
