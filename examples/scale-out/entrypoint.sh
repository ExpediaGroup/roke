#!/bin/sh
# ROLE=lease runs the lease service and ROLE=pod a shared-store pod; the rest is a routed node.
# REPLICATION=images (default): the node alone; the kernel images slots into /blobs.
# REPLICATION=litestream: restore this node's slots from /blobs/litestream when the volume has
# none, then run the node under Litestream, which ships WAL frames to /blobs/litestream.
set -eu

case "${ROLE:-node}" in
  lease) exec bun /app/lease-service.js ;;
  pod) exec bun /app/pod.js ;;
esac

if [ "${REPLICATION:-images}" != "litestream" ]; then
  exec bun /app/node.js
fi

cat > /etc/litestream.yml <<EOF
dbs:
  - dir: /data
    pattern: "slot-*.db"
    watch: true
    replica:
      url: file:///blobs/litestream
      sync-interval: ${LITESTREAM_SYNC_INTERVAL:-1s}
EOF

slot=0
while [ "$slot" -lt "$SLOTS" ]; do
  if [ $((slot % REPLICAS)) -eq "$ORDINAL" ]; then
    name=$(printf 'slot-%04d.db' "$slot")
    litestream restore -if-db-not-exists -if-replica-exists -o "/data/$name" "file:///blobs/litestream/$name"
  fi
  slot=$((slot + 1))
done

exec litestream replicate -config /etc/litestream.yml -exec "bun /app/node.js"
