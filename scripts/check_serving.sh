#!/bin/sh
# Run from the repository root with Helm 3. No cluster or credentials required.
set -eu
chart=helm/mcp-server
rendered=$(mktemp)
trap 'rm -f "$rendered"' EXIT
for service in feature-mcp rag-mcp ml-mcp a2a-delegate drift-api; do
    values=$chart/values/$service.yaml
    helm template "$service" "$chart" -f "$values" >/dev/null
    options=production.enabled=true,image.tag=ci-check
    case "$service" in
        a2a-delegate|drift-api) ;;
        *) options=$options,production.postgresCASecret=pg-ca,feast.sslmode=verify-full ;;
    esac
    helm template "$service" "$chart" -f "$values" --set "$options" >"$rendered"
    test "$(grep -c '^kind: PodDisruptionBudget$' "$rendered")" -eq 1
    grep -Fq 'matchLabelKeys: [pod-template-hash]' "$rendered"
    grep -q 'minDomains: 2' "$rendered"
    grep -q 'whenUnsatisfiable: DoNotSchedule' "$rendered"
    case "$service" in
        a2a-delegate|drift-api) ! grep -q PGSSLROOTCERT "$rendered" || exit 1 ;;
        *) grep -q 'PGSSLROOTCERT' "$rendered" ;;
    esac
    echo "OK $service"
done

for bad in replicas=1 image.tag=dev image.tag=latest feast.sslmode=disable production.postgresCASecret=; do
    if helm template feature-mcp "$chart" -f "$chart/values/feature-mcp.yaml" \
        --set production.enabled=true,image.tag=ci-check,production.postgresCASecret=pg-ca,feast.sslmode=verify-full \
        --set "$bad" >/dev/null 2>&1; then
        echo "Invalid settings accepted: $bad" >&2
        exit 1
    fi
    echo "Rejected $bad"
done
