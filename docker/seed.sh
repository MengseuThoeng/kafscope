#!/usr/bin/env bash
# Creates sample topics, messages and a consumer group with some lag.
# Does nothing when the last step of an earlier run already finished.
set -euo pipefail
cd /opt/kafka/bin

if ./kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list | grep -qx order-service; then
  echo "Sample data is already there."
  exit 0
fi

create() {
  local name=$1 partitions=$2; shift 2
  ./kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --create --if-not-exists \
    --topic "$name" --partitions "$partitions" --replication-factor 1 "$@"
}

# Input lines are: headers <tab> key <tab> value
produce() {
  ./kafka-console-producer.sh --bootstrap-server "$BOOTSTRAP" --topic "$1" \
    --reader-property parse.headers=true --reader-property parse.key=true
}

create orders 6
create payments 3
create user-profiles 3 --config cleanup.policy=compact
create app-logs 1 --config retention.ms=86400000

statuses=(created paid packed shipped delivered)
currencies=(USD EUR KHR)
levels=(INFO INFO INFO WARN ERROR)

for i in $(seq 1 500); do
  printf 'source:web,trace-id:tr-%05d\torder-%d\t{"orderId":%d,"customerId":%d,"status":"%s","total":%d.%02d,"items":[{"sku":"SKU-%d","qty":%d}]}\n' \
    "$i" "$((i % 120))" "$i" "$((i % 40))" "${statuses[i % 5]}" "$((i % 300 + 5))" "$((i % 100))" "$((i % 25))" "$((i % 4 + 1))"
done | produce orders

for i in $(seq 1 200); do
  printf 'source:billing\torder-%d\t{"paymentId":"pay-%d","orderId":%d,"currency":"%s","amount":%d}\n' \
    "$((i % 120))" "$i" "$i" "${currencies[i % 3]}" "$((i % 300 + 5))"
done | produce payments

for i in $(seq 1 40); do
  printf 'source:accounts\tuser-%d\t{"id":%d,"name":"User %d","plan":"%s"}\n' \
    "$i" "$i" "$i" "$([ $((i % 3)) = 0 ] && echo pro || echo free)"
done | produce user-profiles

for i in $(seq 1 300); do
  printf 'host:app-%d\tapp-%d\t%s request %d handled in %dms\n' \
    "$((i % 3))" "$((i % 3))" "${levels[i % 5]}" "$i" "$((i % 90 + 3))"
done | produce app-logs

# Read only part of the topic so the group shows lag.
./kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic orders \
  --group order-service --from-beginning --max-messages 320 --timeout-ms 20000 >/dev/null

echo "Sample data is ready."
