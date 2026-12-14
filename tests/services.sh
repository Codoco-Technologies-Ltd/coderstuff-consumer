#!/bin/sh
# Starts a throwaway PostgreSQL, RabbitMQ and mail catcher for the tests. CI runs this before them.
set -eu
db=consumer-test-postgres
broker=consumer-test-rabbitmq
mail=consumer-test-mailpit
docker rm -f "$db" "$broker" "$mail" >/dev/null 2>&1 || true
docker run -d --name "$db" -p 127.0.0.1:5434:5432 -e POSTGRES_USER=coderstuff -e POSTGRES_PASSWORD=localdev \
    postgres:19.0-alpine >/dev/null
docker run -d --name "$broker" -p 127.0.0.1:5675:5672 -e RABBITMQ_DEFAULT_USER=coderstuff \
    -e RABBITMQ_DEFAULT_PASS=localdev rabbitmq:4.4.1-alpine >/dev/null
docker run -d --name "$mail" -p 127.0.0.1:11025:1025 -p 127.0.0.1:18025:8025 axllent/mailpit:v1.35.1 >/dev/null

# wait_for <container> <check...>
wait_for() {
    container=$1
    shift
    for _ in $(seq 60); do
        docker exec "$container" "$@" >/dev/null 2>&1 && return 0
        sleep 1
    done
    docker logs "$container"
    exit 1
}

wait_for "$db" pg_isready -h 127.0.0.1 -U coderstuff
# A port check: rabbitmqctl run this early writes a cookie the broker then cannot read.
wait_for "$broker" nc -z 127.0.0.1 5672
wait_for "$mail" wget -q -O - http://127.0.0.1:8025/readyz
