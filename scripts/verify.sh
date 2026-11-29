#!/usr/bin/env bash
# Checks that the local dev environment is wired correctly.
# Usage: bash scripts/verify.sh   (run after `docker compose up -d` and `mvn spring-boot:run`)

BASE="${BASE_URL:-http://localhost:8080}"
pass=0; fail=0

check() {  # check "<name>" "<command>"
  if eval "$2" > /dev/null 2>&1; then
    echo "  PASS  $1"; pass=$((pass+1))
  else
    echo "  FAIL  $1"; fail=$((fail+1))
  fi
}

echo "== Tools =="
check "Java 21"            "java -version 2>&1 | grep -q 'version \"21'"
check "Maven"              "mvn -v"
check "Docker Compose v2"  "docker compose version"

echo "== Containers =="
for c in webhook-postgres webhook-redis webhook-kafka webhook-prometheus webhook-grafana; do
  check "$c running" "[ \"\$(docker inspect -f '{{.State.Running}}' $c)\" = true ]"
done
check "Kafka topics created" "docker exec webhook-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:29092 --list | grep -q events.incoming"

echo "== App =="
check "Health UP"              "curl -sf $BASE/actuator/health | grep -q '\"status\":\"UP\"'"
check "Virtual threads active" "curl -sf $BASE/api/v1/ping | grep -q '\"virtualThread\":true'"
check "Prometheus endpoint"    "curl -sf $BASE/actuator/prometheus | grep -q jvm_memory"
check "DB tables migrated"     "docker exec webhook-postgres psql -U webhook -d webhook -tAc \"select count(*) from information_schema.tables where table_name in ('tenants','events','delivery_attempts')\" | grep -q 3"

echo
echo "Passed: $pass   Failed: $fail"
[ "$fail" -eq 0 ]
