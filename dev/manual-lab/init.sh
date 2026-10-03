#!/usr/bin/env bash
# Creates the lab's topics (from topics.txt) and ACLs, idempotently, as the `admin` super user.
# The exporter gets exactly the README's ACLs ("Before you deploy"); producer and consumer get only what they need.
set -euo pipefail
BOOTSTRAP=broker1:9092
ADMIN=/secrets/admin.properties

while read -r topic partitions _rate; do
  [[ -z "${topic:-}" || "$topic" == \#* ]] && continue
  kafka-topics --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN" --create --if-not-exists \
    --topic "$topic" --partitions "$partitions" --replication-factor 3
done < /lab/topics.txt

acl() { kafka-acls --bootstrap-server "$BOOTSTRAP" --command-config "$ADMIN" --add "$@" >/dev/null; }
acl --allow-principal User:exporter --operation Read --topic __consumer_offsets
# One prefixed binding covers every shard's MONITORING_GROUP_ID (README "Scaling and tuning").
acl --allow-principal User:exporter --operation Describe --resource-pattern-type prefixed --group backlog-drain-exporter-lab-
acl --allow-principal User:exporter --operation Describe --topic '*'
acl --allow-principal User:producer --operation Write --operation Describe --topic '*'
acl --allow-principal User:consumer --operation Read --operation Describe --topic '*'
acl --allow-principal User:consumer --operation Read --group '*'
echo "lab init complete"
