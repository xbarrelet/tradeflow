#!/bin/bash

# Import Docker images into k3s containerd
echo "Importing Docker images into k3s..."

IMAGES=(
    "confluentinc/cp-kafka:7.7.5"
    "confluentinc/cp-schema-registry:7.7.5"
    "grafana/grafana:12.2"
    "prom/prometheus:v3.6.0"
    "clickhouse/clickhouse-server:25.9"
    "provectuslabs/kafka-ui:latest"
    "redis:8.2"
    "grafana/grafana:12.2"
    "spoonest/clickhouse-tabix-web-client:latest"
)

for image in "${IMAGES[@]}"; do
    if docker image inspect "$image" &> /dev/null; then
        echo "Importing $image..."
        docker save "$image" | sudo k3s ctr images import -
    else
        echo "Warning: $image not found in Docker, pulling first..."
        docker pull "$image"
        docker save "$image" | sudo k3s ctr images import -
    fi
done

echo "Done! Images imported to k3s containerd."
