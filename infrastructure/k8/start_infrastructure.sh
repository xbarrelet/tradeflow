#!/bin/bash

set -e

echo "🚀 Deploying TradeFlow Infrastructure to Kubernetes..."

# Colors for output
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

echo -e "${YELLOW}Importing docker images into k3s...${NC}"
./import_images_to_k3s.sh

echo -e "${YELLOW}Creating namespace...${NC}"
kubectl apply -f namespace.yaml

echo -e "${YELLOW}Deploying Kafka...${NC}"
kubectl apply -f pv-kakfa.yaml
kubectl apply -f kafka-deployment.yaml
echo "Waiting for Kafka to be ready..."
kubectl wait --for=condition=ready pod -l app=kafka -n tradeflow --timeout=300s


echo -e "${YELLOW}Deploying Schema Registry...${NC}"
kubectl apply -f kafka-schema-registry.yaml 
kubectl wait --for=condition=ready pod -l app=kafka-schema-registry -n tradeflow --timeout=120s

kubectl create -f kafka-ui-deployment.yaml

echo "📝 Creating Kafka Topics for TradeFlow..."
sleep 3
# Tier 1: Raw Market Data (from exchanges)
# 5 partitions for the trades topics as it will get the most messages but 2(-3) would be enough as I'm tracking
# only 2 symbols for now. The key of messages is always the symbol.
declare -A TOPICS=(
    ["market.trades"]="5:1:86400000"               # Raw trade events, 24h retention.
    ["market.quotes"]="3:1:86400000"               # Raw quote/BBO events, 24h retention
    ["market.orderbook"]="3:1:86400000"            # Raw order book snapshots, 24h retention
    ["market.tickers"]="3:1:86400000"              # Raw ticker/24h stats, 24h retention

    # Tier 2: Enriched/Processed Data
    ["market.trades.enriched"]="5:1:86400000"      # Enriched trades with calculated fields
    ["market.candles.1m"]="3:1:604800000"          # 1-minute OHLCV candles, 7 days retention
    ["market.candles.5m"]="3:1:604800000"          # 5-minute OHLCV candles, 7 days retention
    ["market.candles.1h"]="3:1:2592000000"         # 1-hour OHLCV candles, 30 days retention
    ["market.metrics"]="3:1:86400000"              # Aggregated market metrics
    ["dead-letter.events"]="1:1:86400000"

    # Tier 3: Business Events
    ["trading.arbitrage.alerts"]="3:1:86400000"    # Arbitrage opportunities
    ["trading.risk.alerts"]="3:1:86400000"         # Risk alerts
)

for topic in "${!TOPICS[@]}"; do
    IFS=':' read -r partitions replication retention <<< "${TOPICS[$topic]}"

    echo "Creating topic: $topic (partitions=$partitions, retention=${retention}ms)"

    kubectl exec -n tradeflow kafka-0 -- kafka-topics \
        --bootstrap-server localhost:9092 \
        --create \
        --topic "$topic" \
        --partitions "$partitions" \
        --replication-factor "$replication" \
        --config retention.ms="$retention" \
        --config compression.type=snappy \
        --config min.insync.replicas=1 \
        --if-not-exists
done

echo ""
echo "✅ All topics created successfully!"
echo ""
echo "📋 Listing all topics:"
kubectl exec -n tradeflow kafka-0 -- kafka-topics --bootstrap-server localhost:9092 --list

echo -e "${YELLOW}Deploying ClickHouse...${NC}"
kubectl apply -f pv-clickhouse.yaml
kubectl apply -f clickhouse-deployment.yaml
kubectl wait --for=condition=ready pod -l app=clickhouse -n tradeflow --timeout=180s

echo -e "${YELLOW}Deploying Redis...${NC}"
kubectl apply -f redis-deployment.yaml
kubectl wait --for=condition=ready pod -l app=redis -n tradeflow --timeout=60s

echo -e "${YELLOW}Deploying Prometheus...${NC}"
kubectl apply -f prometheus-deployment.yaml
kubectl wait --for=condition=ready pod -l app=prometheus -n tradeflow --timeout=120s

echo -e "${YELLOW}Deploying Grafana... Please be advised that I haven't finished creating the dashboard for it, most are not working correctly.${NC}"
kubectl apply -f grafana-deployment.yaml
kubectl wait --for=condition=ready pod -l app=grafana -n tradeflow --timeout=120s
