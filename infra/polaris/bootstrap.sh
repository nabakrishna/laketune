#!/bin/sh
set -e
docker run --rm \
  --network laketune_default \
  -e POLARIS_PERSISTENCE_TYPE=relational-jdbc \
  -e QUARKUS_DATASOURCE_JDBC_URL="jdbc:postgresql://postgres:5432/${POLARIS_DB_NAME}" \
  -e QUARKUS_DATASOURCE_USERNAME="${POSTGRES_USER}" \
  -e QUARKUS_DATASOURCE_PASSWORD="${POSTGRES_PASSWORD}" \
  apache/polaris-admin-tool:1.9.1 \
  bootstrap \
  --realm="${POLARIS_REALM}" \
  --credential="${POLARIS_REALM},${POLARIS_CLIENT_ID},${POLARIS_CLIENT_SECRET}"
