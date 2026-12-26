#!/usr/bin/env bash
# Creates sample topics, messages and a consumer group with some lag.
# Skips what an earlier run already finished.
set -euo pipefail
cd /opt/kafka/bin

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

# Avro messages with a schema in the Schema Registry.
seed_shipments() {
  local schema answer id prefix
  schema='{"type":"record","name":"Shipment","namespace":"kafscope.sample","fields":[{"name":"trackingCode","type":"string"},{"name":"orderId","type":"string"},{"name":"carrier","type":"string"},{"name":"status","type":{"type":"enum","name":"Status","symbols":["PACKED","IN_TRANSIT","DELIVERED"]}},{"name":"parcels","type":"int"},{"name":"note","type":["null","string"],"default":null}]}'
  # Before it knows that it is the primary, the registry forwards new schemas to
  # itself until they time out.
  for _ in $(seq 1 60); do
    if ! wget -T 3 -qO- "$REGISTRY/_health" 2>/dev/null | grep -q '"schema_registry_is_primary": *true'; then
      sleep 1
      continue
    fi
    answer=$(wget -T 10 -qO- --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
      --post-data "{\"schema\":\"${schema//\"/\\\"}\"}" "$REGISTRY/subjects/shipments-value/versions" 2>/dev/null) && break
    sleep 1
  done
  id=$(sed -n 's/.*"id": *\([0-9]*\).*/\1/p' <<<"${answer:-}")
  if [ -z "$id" ]; then
    echo "The Schema Registry did not answer, so there is no topic with Avro messages."
    return
  fi
  # A second version, to compare with the first. The messages keep that one.
  schema=${schema/%']}'/',{"name":"weightKg","type":["null","double"],"default":null}]}'}
  wget -T 10 -qO /dev/null --header 'Content-Type: application/vnd.schemaregistry.v1+json' \
    --post-data "{\"schema\":\"${schema//\"/\\\"}\"}" "$REGISTRY/subjects/shipments-value/versions" ||
    echo "The Schema Registry refused the second version of the sample schema."
  # A zero byte and the schema ID, then the fields. The console producer reads
  # lines of text, so no field may hold a line break or a byte above 127.
  prefix=$(printf '\\x00\\x%02x\\x%02x\\x%02x\\x%02x' $((id >> 24 & 255)) $((id >> 16 & 255)) $((id >> 8 & 255)) $((id & 255)))
  text() { printf '\\x%02x%s' $((${#1} * 2)) "$1"; }

  create shipments 3
  local carriers=(DHL UPS Maersk) i note
  for i in $(seq 1 60); do
    note='\x00'
    [ $((i % 4)) = 0 ] && note="\\x02$(text 'Leave at the door')"
    printf 'source:warehouse\torder-%d\t%b\n' "$i" \
      "$prefix$(text "$(printf 'TRK-%04d' "$i")")$(text "order-$i")$(text "${carriers[i % 3]}")$(printf '\\x%02x\\x%02x' $((i % 3 * 2)) $((i % 4 * 2 + 2)))$note"
  done | produce shipments
}

# Some payments again, as Spring leaves them when an application gave up.
seed_dead_letters() {
  local lines errors classes i=0 n part offset key value
  lines=$(./kafka-console-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic payments --from-beginning \
    --max-messages 200 --timeout-ms 10000 --formatter-property print.partition=true \
    --formatter-property print.offset=true --formatter-property print.key=true 2>/dev/null | awk 'NR % 14 == 0') || true
  [ -n "$lines" ] || return 0

  errors=('Card service did not answer within 5000 ms' 'Account is locked' 'Unknown currency KHR')
  classes=(java.net.SocketTimeoutException com.example.billing.AccountLockedException com.example.billing.UnknownCurrencyException)
  create payments.DLT 1
  while IFS=$'\t' read -r part offset key value; do
    n=$((i++ % 2))
    [[ $value == *KHR* ]] && n=2
    printf 'source:billing,%s:payments,%s:%d,%s:%d,%s:billing-service,%s:%s,%s:%s\t%s\t%s\n' \
      kafka_dlt-original-topic kafka_dlt-original-partition "${part#Partition:}" \
      kafka_dlt-original-offset "${offset#Offset:}" kafka_dlt-original-consumer-group \
      kafka_dlt-exception-fqcn "${classes[n]}" kafka_dlt-exception-message "${errors[n]}" "$key" "$value"
  done <<<"$lines" | produce payments.DLT
}

# Connectors that copy between topics and files inside the Connect container.
# One fails, because it expects JSON and the keys are plain text.
seed_connectors() {
  local have='' file=org.apache.kafka.connect.file
  for _ in $(seq 1 60); do
    have=$(wget -T 3 -qO- "$CONNECT/connectors" 2>/dev/null) && break
    sleep 1
  done
  if [ -z "$have" ]; then
    echo "Kafka Connect did not answer, so there are no sample connectors."
    return
  fi
  [ "$have" = '[]' ] || return 0

  add() {
    wget -T 30 -qO /dev/null --header 'Content-Type: application/json' --post-data "$1" "$CONNECT/connectors" ||
      echo "Kafka Connect refused a sample connector."
  }
  add '{"name":"stores-from-file","config":{"connector.class":"'$file'.FileStreamSourceConnector","tasks.max":"1","file":"/tmp/stores.txt","topic":"stores"}}'
  add '{"name":"orders-to-file","config":{"connector.class":"'$file'.FileStreamSinkConnector","tasks.max":"2","file":"/tmp/orders.txt","topics":"orders"}}'
  add '{"name":"payments-to-file","initial_state":"PAUSED","config":{"connector.class":"'$file'.FileStreamSinkConnector","tasks.max":"1","file":"/tmp/payments.txt","topics":"payments"}}'
  add '{"name":"user-profiles-to-file","config":{"connector.class":"'$file'.FileStreamSinkConnector","tasks.max":"1","file":"/tmp/user-profiles.txt","topics":"user-profiles","key.converter":"org.apache.kafka.connect.json.JsonConverter","key.converter.schemas.enable":"false"}}'
}

# Permissions of made-up applications. Nobody logs in here, so they only show
# what the ACLs page looks like.
seed_acls() {
  acls() {
    ./kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --add "$@" >/dev/null || echo "Kafka refused a sample ACL."
  }
  acls --allow-principal User:order-service --operation Read --topic orders --group order-service
  acls --allow-principal User:web-shop --operation Write --topic orders --topic payments
  acls --allow-principal User:reporting --operation Read --topic '*'
  acls --allow-principal User:reporting --operation Read --group reporting- --resource-pattern-type prefixed
  acls --deny-principal User:reporting --operation Read --topic user-profiles
}

# A share group, whose consumers take orders like workers on one queue. It
# rejected a few, which Kafka moved to its dead letter topic.
seed_share_group() {
  create dlq.order-packing 1 --config errors.deadletterqueue.group.enable=true
  ./kafka-configs.sh --bootstrap-server "$BOOTSTRAP" --alter --entity-type groups --entity-name order-packing --add-config \
    share.auto.offset.reset=earliest,errors.deadletterqueue.topic.name=dlq.order-packing,errors.deadletterqueue.copy.record.enable=true
  pack() {
    ./kafka-console-share-consumer.sh --bootstrap-server "$BOOTSTRAP" --topic orders --group order-packing --timeout-ms 20000 "$@" >/dev/null
  }
  pack --max-messages 5 --reject
  pack --max-messages 240
}

seed_main() {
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
}

if ! ./kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" --list | grep -qx order-service; then
  seed_main
fi
if ! ./kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list | grep -qx payments.DLT; then
  seed_dead_letters
fi
if ! ./kafka-share-groups.sh --bootstrap-server "$BOOTSTRAP" --list | grep -qx order-packing; then
  seed_share_group || echo "Could not add the sample share group."
fi
if [ -n "${REGISTRY:-}" ] && ! ./kafka-topics.sh --bootstrap-server "$BOOTSTRAP" --list | grep -qx shipments; then
  seed_shipments
fi
if [ -n "${CONNECT:-}" ]; then
  seed_connectors
fi
if ./kafka-acls.sh --bootstrap-server "$BOOTSTRAP" --list 2>/dev/null | grep -q 'principal=User:'; then
  : # there are some already
else
  seed_acls
fi
echo "Sample data is ready."
