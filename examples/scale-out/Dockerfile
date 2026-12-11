# The node, the lease service and the pod are bundled on the host (`bun build --target=bun`, roke,
# zod and pg inlined, bun:sqlite a builtin), so the image needs no registry access and no install
# step. One image runs all three; `ROLE` picks. Litestream rides along for the replication
# comparison; `entrypoint.sh` decides whether it wraps the node.
FROM litestream/litestream:0.5.17 AS litestream

FROM oven/bun:1.4.2
COPY --from=litestream /usr/local/bin/litestream /usr/local/bin/litestream
WORKDIR /app
COPY .data/build/node.js .data/build/lease-service.js .data/build/pod.js ./
COPY entrypoint.sh ./entrypoint.sh
STOPSIGNAL SIGTERM
ENTRYPOINT ["sh", "/app/entrypoint.sh"]
