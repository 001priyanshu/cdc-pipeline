#!/usr/bin/env bash
# Live side-by-side row counts: Postgres (source) vs MongoDB (destination).
# Both should track together; `diff` returns to 0 when the pipeline is caught up.
# Talks to the containers by name, so it works from any directory. Ctrl-C to stop.

echo "Watching 'orders' — PG (source) vs Mongo (destination). Ctrl-C to stop."
while true; do
  pg=$(docker exec cdc_postgres psql -U cdc -d shop -tAc 'select count(*) from orders' 2>/dev/null | tr -dc 0-9)
  mo=$(docker exec cdc_mongo mongosh shop --quiet --eval 'db.orders.countDocuments({_deleted:{$ne:true}})' 2>/dev/null | tr -dc 0-9)
  printf "\rPG orders: %-9s | Mongo orders: %-9s | diff: %-5s" "${pg:-?}" "${mo:-?}" "$(( ${pg:-0} - ${mo:-0} ))"
  sleep 1
done
