# One-shot helper that installs a netem qdisc into another container's network
# namespace (docker run --network container:<target> --cap-add NET_ADMIN). The
# qdisc belongs to the namespace, so it outlives this container.
FROM alpine:3
RUN apk add --no-cache iproute2
ENTRYPOINT ["tc"]
