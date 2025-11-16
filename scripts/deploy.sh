#!/bin/bash

# Deployment script for Stream Processor
set -e

# Colors for output
RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
NC='\033[0m' # No Color

# Configuration
ENVIRONMENT=${1:-"staging"}
VERSION=${2:-"latest"}
NAMESPACE="synthoraai"

echo -e "${GREEN}=== SynthoraAI Stream Processor Deployment ===${NC}"
echo -e "Environment: ${YELLOW}${ENVIRONMENT}${NC}"
echo -e "Version: ${YELLOW}${VERSION}${NC}"
echo ""

# Validate environment
if [[ ! "$ENVIRONMENT" =~ ^(staging|production)$ ]]; then
    echo -e "${RED}Error: Environment must be 'staging' or 'production'${NC}"
    exit 1
fi

# Check prerequisites
echo -e "${GREEN}Checking prerequisites...${NC}"

if ! command -v kubectl &> /dev/null; then
    echo -e "${RED}kubectl is not installed${NC}"
    exit 1
fi

if ! command -v docker &> /dev/null; then
    echo -e "${RED}docker is not installed${NC}"
    exit 1
fi

# Set context based on environment
if [ "$ENVIRONMENT" == "production" ]; then
    KUBE_CONTEXT="production-cluster"
else
    KUBE_CONTEXT="staging-cluster"
fi

echo -e "${GREEN}Switching to $KUBE_CONTEXT context...${NC}"
kubectl config use-context "$KUBE_CONTEXT" || {
    echo -e "${RED}Failed to switch context${NC}"
    exit 1
}

# Create namespace if it doesn't exist
echo -e "${GREEN}Creating namespace...${NC}"
kubectl apply -f k8s/namespace.yaml

# Create secrets (if not exists)
echo -e "${GREEN}Checking secrets...${NC}"
if ! kubectl get secret stream-processor-secrets -n "$NAMESPACE" &> /dev/null; then
    echo -e "${YELLOW}Secrets not found. Please create them manually:${NC}"
    echo "kubectl create secret generic stream-processor-secrets -n $NAMESPACE \\"
    echo "  --from-literal=redis-url=redis://redis:6379 \\"
    echo "  --from-literal=mongodb-uri=mongodb://mongo:27017 \\"
    echo "  --from-literal=google-ai-api-key=YOUR_API_KEY"
    read -p "Press enter when secrets are created..."
fi

# Apply ConfigMaps
echo -e "${GREEN}Applying ConfigMaps...${NC}"
kubectl apply -f k8s/configmap.yaml

# Build and push Docker image
echo -e "${GREEN}Building Docker image...${NC}"
docker build -t synthoraai/stream-processor:$VERSION .
docker tag synthoraai/stream-processor:$VERSION synthoraai/stream-processor:latest

echo -e "${GREEN}Pushing Docker image...${NC}"
docker push synthoraai/stream-processor:$VERSION
docker push synthoraai/stream-processor:latest

# Update deployment
echo -e "${GREEN}Deploying application...${NC}"
kubectl apply -f k8s/deployment.yaml
kubectl apply -f k8s/ingress.yaml

# Wait for rollout
echo -e "${GREEN}Waiting for rollout to complete...${NC}"
kubectl rollout status deployment/stream-processor -n "$NAMESPACE" --timeout=5m

# Check deployment health
echo -e "${GREEN}Checking deployment health...${NC}"
READY_PODS=$(kubectl get deployment stream-processor -n "$NAMESPACE" -o jsonpath='{.status.readyReplicas}')
DESIRED_PODS=$(kubectl get deployment stream-processor -n "$NAMESPACE" -o jsonpath='{.spec.replicas}')

if [ "$READY_PODS" == "$DESIRED_PODS" ]; then
    echo -e "${GREEN}✓ Deployment successful! $READY_PODS/$DESIRED_PODS pods ready${NC}"
else
    echo -e "${RED}✗ Deployment may have issues: $READY_PODS/$DESIRED_PODS pods ready${NC}"
    kubectl get pods -n "$NAMESPACE" -l app=stream-processor
    exit 1
fi

# Display service info
echo ""
echo -e "${GREEN}=== Deployment Information ===${NC}"
kubectl get deployment stream-processor -n "$NAMESPACE"
kubectl get service stream-processor -n "$NAMESPACE"
kubectl get ingress stream-processor-ingress -n "$NAMESPACE"

# Show recent logs
echo ""
echo -e "${GREEN}Recent logs:${NC}"
kubectl logs -n "$NAMESPACE" -l app=stream-processor --tail=20

echo ""
echo -e "${GREEN}=== Deployment Complete! ===${NC}"
echo -e "Monitor logs: ${YELLOW}kubectl logs -f -n $NAMESPACE -l app=stream-processor${NC}"
echo -e "Check pods: ${YELLOW}kubectl get pods -n $NAMESPACE -l app=stream-processor${NC}"
echo -e "Check health: ${YELLOW}curl https://stream.synthoraai.com/health${NC}"
