#!/bin/sh
set -eu
topics="weather.raw rainfall.raw water-level.raw river-discharge.raw reservoir.raw official-alerts.raw station-metadata environment.validated environment.aggregated risk.indicators dead-letter late-events replay.events pipeline.audit cdc.stations cdc.thresholds"
for topic in $topics; do
  /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "hydro.$topic" --partitions 3 --replication-factor 1
done
