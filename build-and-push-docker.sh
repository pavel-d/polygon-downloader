#!/bin/bash

set -e

echo "Building and pushing Docker images..."

# Build and push downloader image
echo "Building downloader image..."
docker buildx build --platform linux/amd64 -f Dockerfile.downloader -t ghcr.io/pavel-d/polygon-downloader:latest --push .

# Build and push importer image
echo "Building importer image..."
docker buildx build --platform linux/amd64 -f Dockerfile.importer -t ghcr.io/pavel-d/polygon-importer:latest --push .

# Build and push repacker image
echo "Building repacker image..."
docker buildx build --platform linux/amd64 -f Dockerfile.repacker -t ghcr.io/pavel-d/polygon-repacker:latest --push .
