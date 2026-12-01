#!/usr/bin/env bash

set -u

DB="${MALLA_WORLD_DB_CONTAINER:-world_malla-postgres-1}"

exec 9>/run/lock/malla-world-maintenance.lock
flock -n 9 || exit 0

FAILED=0

pg() {
    docker exec -i "$DB" sh -c \
    'exec psql -X -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "${POSTGRES_DB:-$POSTGRES_USER}" "$@"' \
    sh "$@"
}

refresh() {
    local name="$1"
    local timeout="$2"
    local query="$3"

    echo "$(date -Is) | $name"

    if ! pg -c "
        SET statement_timeout = '$timeout';
        SET lock_timeout = '250ms';
        $query
    "; then
        echo "WARNING: $name deferred"
        FAILED=1
    fi
}

echo "$(date -Is) | Position cache"

TOTAL=0
SIZE=50

for ATTEMPT in $(seq 1 20); do
    REMAINING=$((500 - TOTAL))

    [ "$REMAINING" -gt 0 ] || break

    if [ "$SIZE" -gt "$REMAINING" ]; then
        SIZE=$REMAINING
    fi

    if COUNT=$(pg -qAt         -c "SET statement_timeout = '2s'"         -c "SET lock_timeout = '250ms'"         -c "SELECT public.malla_world_refresh_positions($SIZE);"
    ); then

        if [[ ! "$COUNT" =~ ^[0-9]+$ ]]; then
            echo "WARNING: unexpected refresh result"
            FAILED=1
            break
        fi

        TOTAL=$((TOTAL + COUNT))

        echo "Attempt $ATTEMPT: $COUNT/$SIZE nodes"

        [ "$COUNT" -ge "$SIZE" ] || break

        sleep 0.1

    else

        if [ "$SIZE" -gt 10 ]; then
            SIZE=10
        elif [ "$SIZE" -gt 1 ]; then
            SIZE=1
        else
            echo "WARNING: Position cache deferred"
            FAILED=1
            break
        fi

        echo "Retry with batch size $SIZE"

    fi
done

echo "Total refreshed positions: $TOTAL"

refresh \
    "Hourly node analytics" \
    "10s" \
    "SELECT public.malla_world_refresh_node_hourly() AS refreshed_hours;"

refresh \
    "Daily RF aggregations" \
    "30s" \
    "SELECT public.malla_world_refresh_rf() AS refreshed_days;"

exit "$FAILED"
