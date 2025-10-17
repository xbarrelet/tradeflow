#!/bin/bash

# Check if k3s is already installed
if ! command -v k3s &> /dev/null; then
    echo "Installing k3s..."
    curl -sfL https://get.k3s.io | sh -s - --write-kubeconfig-mode 644 --disable traefik
else
    echo "Starting k3s..."
    sudo systemctl start k3s
fi

# Configure k3s to use local Docker registry
echo "Configuring local Docker registry..."
sudo mkdir -p /etc/rancher/k3s
sudo cp infrastructure/k8/registries.yaml /etc/rancher/k3s/registries.yaml

# Restart k3s to apply registry configuration
sudo systemctl restart k3s
sleep 5

# Setup kubeconfig
mkdir -p $HOME/.kube
sudo cp /etc/rancher/k3s/k3s.yaml $HOME/.kube/config
sudo chown $(id -u):$(id -g) $HOME/.kube/config

# Wait for node to be ready
kubectl wait --for=condition=Ready node --all --timeout=60s

# Create namespace if it doesn't exist
kubectl create namespace tradeflow --dry-run=client -o yaml | kubectl apply -f -
kubectl config set-context --current --namespace=tradeflow

echo "k3s cluster is ready! (Make sure VPN is OFF)"
sleep 3
watch -n 2 kubectl get pods --all-namespaces
