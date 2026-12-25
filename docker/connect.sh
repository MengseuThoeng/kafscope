#!/usr/bin/env bash
# Starts a Kafka Connect worker with the file connectors that come with Kafka.
set -euo pipefail

# What the sample source connector reads.
printf '%s\n' 'Phnom Penh, Street 240' 'Siem Reap, Pub Street' 'Battambang, Street 3' 'Kampot, River Road' >/tmp/stores.txt

cat >/tmp/connect.properties <<EOF
bootstrap.servers=$BOOTSTRAP
group.id=sample-connect
listeners=http://0.0.0.0:8083
rest.advertised.host.name=connect
plugin.path=$(echo /opt/kafka/libs/connect-file-*.jar),/opt/plugins
key.converter=org.apache.kafka.connect.storage.StringConverter
value.converter=org.apache.kafka.connect.storage.StringConverter
config.storage.topic=_connect-configs
offset.storage.topic=_connect-offsets
status.storage.topic=_connect-status
config.storage.replication.factor=1
offset.storage.replication.factor=1
status.storage.replication.factor=1
offset.storage.partitions=1
status.storage.partitions=1
EOF
exec /opt/kafka/bin/connect-distributed.sh /tmp/connect.properties
