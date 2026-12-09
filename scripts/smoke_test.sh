#!/usr/bin/env bash
# Runs the whole pipeline in its own Compose project and checks what reaches
# PostgreSQL. SMOKE_STAGES selects stages; the default is all of them.
set -Eeuo pipefail

cd -- "$(dirname -- "$0")/.."
export COMPOSE_PROJECT_NAME="${SMOKE_PROJECT:-crypto-pipeline-smoke-$$-${RANDOM}}"
export COLLECTOR__BINANCE_BASE_URL=ws://replay:8080
# Every stream kind, so that the replay sends every fixture and each topic is read.
export COLLECTOR__STREAMS=depth@100ms,trade,aggTrade,kline_1m
# Other host ports than the demo, so both can run at the same time.
export POSTGRES_HOST_PORT="${SMOKE_POSTGRES_PORT:-15432}" KAFKA_HOST_PORT="${SMOKE_KAFKA_PORT:-19092}"
export COLLECTOR_HOST_PORT="${SMOKE_COLLECTOR_PORT:-19090}" PROCESSOR_HOST_PORT="${SMOKE_PROCESSOR_PORT:-19091}"
# Git Bash must not rewrite paths that are meant for the containers.
export MSYS_NO_PATHCONV=1

cleanup() {
    local status=$?
    if (( status != 0 )); then
        docker compose logs --tail=50 kafka topics postgres replay collector processor >&2 || true
    fi
    docker compose down -v --remove-orphans
    exit "$status"
}
trap cleanup EXIT

fail() {
    echo "FAILED: $*" >&2
    exit 1
}

# Without this, a command that fails unexpectedly would end the test without a word.
trap 'echo "FAILED: line $LINENO: $BASH_COMMAND" >&2' ERR

sql() {
    docker compose exec -T postgres psql -U postgres -d crypto -Atc "$1"
}

# wait_for SECONDS "what" command...: repeat the command until it succeeds.
wait_for() {
    local limit=$1 what=$2 start=$SECONDS
    shift 2
    until "$@" > /dev/null 2>&1; do
        (( SECONDS - start < limit )) || fail "$what (waited ${limit}s)"
        sleep 1
    done
    echo "  $what: $(( SECONDS - start ))s"
}

# row_count TABLE CONDITION EXPECTED
row_count() {
    [[ "$(sql "SELECT count(*) FROM $1 WHERE $2")" == "$3" ]]
}

group() {
    docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
        --bootstrap-server kafka:29092 --describe --group crypto-processor 2> /dev/null
}

# The consumer that owns the trades topic. Fails when there is none.
consumer_id() {
    group | awk '$2 == "crypto.trades" && $7 != "-" { print $7; found = 1 } END { exit !found }'
}

# Sets "owner" to the consumer that owns the trades topic.
find_owner() {
    wait_for 90 "processor has its partitions" consumer_id
    owner=$(consumer_id) || fail "the processor lost its partitions again"
}

has_new_consumer() {
    local id
    id=$(consumer_id) && [[ "$id" != "$1" ]]
}

# All four topics are read and committed to the end.
lag_is_zero() {
    group | awk '$2 ~ /^crypto\./ { seen++; if ($4 != $5 || $4 == "-") bad = 1 }
                 END { exit bad || seen != 4 }'
}

produce_trades() {
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-producer.sh \
        --bootstrap-server kafka:29092 --topic crypto.trades
}

# trade SYMBOL ID PRICE
trade() {
    printf '{"Trade":{"stream_id":"smoke@trade","symbol":"%s","trade_id":%s,"price":"%s",' "$1" "$2" "$3"
    printf '"quantity":"0.5","timestamp":1760000000000,"is_buyer_maker":false}}\n'
}

dlq_messages() {
    docker compose exec -T kafka /opt/kafka/bin/kafka-console-consumer.sh \
        --bootstrap-server kafka:29092 --topic crypto.dlq --from-beginning \
        --property print.headers=true --timeout-ms 8000 2> /dev/null || true
}

# get SERVICE PORT PATH: the full HTTP response, headers included.
get() {
    docker compose exec -T "$1" bash -c "exec 3<>/dev/tcp/127.0.0.1/$2
        printf 'GET $3 HTTP/1.0\r\n\r\n' >&3; cat <&3" | tr -d '\r'
}

# answer_has SERVICE PORT PATH GREP_ARGUMENTS...
# Reads the whole answer first: "get | grep -q" stops at the first match, and then "tr" on
# Ubuntu 26.04 fails if more of the answer follows.
answer_has() {
    local answer
    answer=$(get "$1" "$2" "$3") || return 1
    shift 3
    grep -q "$@" <<< "$answer"
}

health_is() {
    answer_has processor 9091 /health "^HTTP/1.. $1 "
}

replay_is_stored() {
    [[ "$(sql "SELECT symbol, trade_id, price, quantity, quote_quantity FROM trades WHERE stream_id = 'btcusdt@trade' AND trade_id = 424242")" == 'BTCUSDT|424242|65000.00|0.001|65' ]] \
        && [[ "$(sql "SELECT symbol, first_update_id, final_update_id, bids->0->>'price', asks->0->>'quantity' FROM order_books WHERE stream_id = 'btcusdt@depth@100ms' AND final_update_id = 402")" == 'BTCUSDT|400|402|64999.00|0.021' ]] \
        && [[ "$(sql "SELECT symbol, agg_trade_id, price, quantity, first_trade_id, last_trade_id FROM agg_trades WHERE stream_id = 'btcusdt@aggTrade'")" == 'BTCUSDT|212121|65000.00|0.003|424240|424242' ]] \
        && [[ "$(sql "SELECT symbol, \"interval\", open_time, open, high, low, close, volume, trade_count FROM klines WHERE stream_id = 'btcusdt@kline_1m'")" == 'BTCUSDT|1m|1759999980000|64990.00|65010.00|64980.00|65000.00|1.250|43' ]]
}

stage_replay() {
    echo "== Replayed events reach PostgreSQL exactly once"
    wait_for 120 "all four rows stored" replay_is_stored
    for service in "collector 9090" "processor 9091"; do
        # shellcheck disable=SC2086 # two arguments
        answer_has $service /metrics -ix 'content-type: text/plain; version=0.0.4' \
            || fail "$service: /metrics has no Content-Type"
    done
}

stage_restart() {
    echo "== A processor restart neither repeats nor loses events"
    wait_for 30 "offsets committed" lag_is_zero
    find_owner
    docker compose restart processor
    wait_for 90 "processor has its partitions back" has_new_consumer "$owner"
    trade RESTART 1 10.00 | produce_trades
    wait_for 60 "new trade stored" row_count trades "symbol = 'RESTART'" 1
    replay_is_stored || fail "the restart changed the replayed rows"
    wait_for 30 "offsets committed" lag_is_zero
    answer_has processor 9091 /metrics -x 'messages_processed_total 1' \
        || fail "the restarted processor must read only the new trade"
}

stage_bad_rows() {
    echo "== Bad messages go to the DLQ and the others are stored"
    wait_for 90 "processor has its partitions" consumer_id
    {
        trade BAD_ROWS 1 10.00
        trade BAD_ROWS 2 abc
        trade 'NUL\u0000' 3 10.00
        echo 'not json'
        trade "$(printf 'LONG%.0s' {1..1000})" 5 10.00
        trade BAD_ROWS 6 "$(printf 'PRICE%.0s' {1..120000})"
        trade BAD_ROWS 4 10.00
    } | produce_trades
    wait_for 60 "both good trades stored" row_count trades "symbol = 'BAD_ROWS'" 2
    wait_for 30 "offsets committed" lag_is_zero
    local dlq
    dlq=$(dlq_messages)
    (( $(grep -c . <<< "$dlq") == 5 )) || fail "expected 5 DLQ messages, got: ${dlq:0:5000}"
    for text in '"price":"abc"' 'NUL\u0000' 'not json' LONGLONG PRICEPRICE \
        'error:price "abc" is not a plain decimal number' source:crypto.trades/0/; do
        grep -qF "$text" <<< "$dlq" || fail "not in the DLQ: $text"
    done
}

insert_waits_for_lock() {
    [[ "$(sql "SELECT count(*) FROM pg_stat_activity WHERE wait_event_type = 'Lock' AND query LIKE '%INSERT INTO trades%' AND pid <> pg_backend_pid()")" == 1 ]]
}

stage_lost_connection() {
    echo "== A database connection lost in the middle of a batch loses nothing"
    wait_for 90 "processor has its partitions" consumer_id
    { sql "BEGIN; LOCK TABLE trades IN ACCESS EXCLUSIVE MODE; SELECT pg_sleep(300)" || true; } > /dev/null 2>&1 &
    local locker=$!
    wait_for 30 "table locked" row_count pg_locks "relation = 'trades'::regclass AND mode = 'AccessExclusiveLock' AND granted" 1
    { trade LOST 1 10.00; trade LOST 2 10.00; } | produce_trades
    wait_for 60 "insert waits for the lock" insert_waits_for_lock
    sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%INSERT INTO trades%' AND pid <> pg_backend_pid()" > /dev/null
    sql "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE query LIKE '%pg_sleep(300)%' AND pid <> pg_backend_pid()" > /dev/null
    wait "$locker" || true
    wait_for 60 "both trades stored" row_count trades "symbol = 'LOST'" 2
    wait_for 30 "offsets committed" lag_is_zero
}

stage_outage() {
    echo "== Events that arrive while PostgreSQL is down are stored once it is back"
    wait_for 90 "processor has its partitions" consumer_id
    docker compose stop postgres
    trade OUTAGE 1 10.00 | produce_trades
    wait_for 90 "/health reports it" health_is 503
    docker compose start postgres
    wait_for 120 "trade stored" row_count trades "symbol = 'OUTAGE'" 1
    wait_for 30 "offsets committed" lag_is_zero
    health_is 200 || fail "/health must be ok again"
}

stage_settings() {
    echo "== Compose passes documented settings on to the containers"
    local config
    config=$(COLLECTOR__SYMBOLS=solusdt COLLECTOR__LOG_LEVEL=debug PROCESSOR__BATCH_SIZE=7 \
        PROCESSOR__LOG_LEVEL=warn POSTGRES_HOST_PORT=25432 COLLECTOR__STREAMS=trade \
        COLLECTOR__KAFKA_TOPIC_KLINES=candles PROCESSOR__KAFKA_TOPIC_AGG_TRADES=aggregates \
        REPLAY_EVENTS=9 KAFKA_RETENTION_HOURS=5 KAFKA_RETENTION_BYTES=1000 docker compose config)
    for text in 'COLLECTOR__SYMBOLS: solusdt' 'COLLECTOR__LOG_LEVEL: debug' \
        'PROCESSOR__BATCH_SIZE: "7"' 'PROCESSOR__LOG_LEVEL: warn' 'published: "25432"' \
        'COLLECTOR__STREAMS: trade' 'COLLECTOR__KAFKA_TOPIC_KLINES: candles' \
        'PROCESSOR__KAFKA_TOPIC_AGG_TRADES: aggregates' 'REPLAY_EVENTS: "9"' \
        'KAFKA_LOG_RETENTION_HOURS: "5"' 'KAFKA_LOG_RETENTION_BYTES: "1000"'; do
        grep -qF "$text" <<< "$config" || fail "not in the Compose configuration: $text"
    done
    # The running broker uses the retention that Compose sets by default.
    local broker
    broker=$(docker compose exec -T kafka /opt/kafka/bin/kafka-configs.sh --bootstrap-server kafka:29092 \
        --entity-type brokers --entity-name 1 --describe --all)
    for text in 'log.retention.hours=72 ' 'log.retention.bytes=2147483648 ' 'log.segment.bytes=104857600 '         'log.roll.hours=24 '; do
        grep -qF "$text" <<< "$broker" || fail "the broker setting is not $text"
    done
}

# Rows of the made-up symbols in both tables.
synthetic_rows() {
    sql "SELECT (SELECT count(*) FROM trades WHERE symbol IN ('SYNTHAUSDT', 'SYNTHBUSDT'))
              + (SELECT count(*) FROM order_books WHERE symbol IN ('SYNTHAUSDT', 'SYNTHBUSDT'))"
}

synthetic_stored() {
    [[ "$(synthetic_rows)" == "$1" ]]
}

# metric SERVICE PORT NAME: the sum of all lines of a metric, whatever their labels.
metric() {
    get "$1" "$2" /metrics | awk -v name="$3" '$1 == name || index($1, name "{") == 1 { sum += $2 }
        END { printf "%.15g\n", sum }'
}

# lag SERVICE PORT NAME: "sum count" of the histogram NAME_lag_seconds.
lag() {
    echo "$(metric "$1" "$2" "$3_lag_seconds_sum") $(metric "$1" "$2" "$3_lag_seconds_count")"
}

# Made-up events from the replay server. SYNTHETIC_EVENTS and SYNTHETIC_RATE change
# how many and how fast; see "Volume test" in the README.
stage_synthetic() {
    local events=${SYNTHETIC_EVENTS:-5000} rate=${SYNTHETIC_RATE:-0} stats name
    local receive_before store_before receive_after store_after
    echo "== $events made-up events (rate ${rate}/s, 0 = no limit) are all stored, without gaps"
    # The lag of earlier events, such as the old fixture times, is left out below.
    wait_for 120 "replayed fixture rows stored first" replay_is_stored
    receive_before=$(lag collector 9090 receive)
    store_before=$(lag processor 9091 store)
    REPLAY_EVENTS=$events REPLAY_RATE=$rate docker compose up -d --no-build replay
    wait_for $(( 120 + events / 500 )) "all events stored" synthetic_stored "$events"
    for name in trade_id_gaps_total depth_update_gaps_total; do
        [[ "$(metric collector 9090 $name)" == 0 ]] || fail "$name is not 0"
    done
    receive_after=$(lag collector 9090 receive)
    store_after=$(lag processor 9091 store)
    # created_at is the start of the transaction that stored the row.
    stats=$(sql "SELECT count(*), round(extract(epoch FROM max(created_at) - min(created_at))::numeric, 1)
                 FROM (SELECT created_at FROM trades WHERE symbol IN ('SYNTHAUSDT', 'SYNTHBUSDT')
                       UNION ALL
                       SELECT created_at FROM order_books WHERE symbol IN ('SYNTHAUSDT', 'SYNTHBUSDT')) AS stored")
    awk -F'|' '{ printf "  %s rows, %s s from the first to the last batch", $1, $2 }
        $2 > 0 { printf ": %.0f rows per second", $1 / $2 } END { print "" }' <<< "$stats"
    awk -v events="$events" -v r0="$receive_before" -v r1="$receive_after" \
        -v s0="$store_before" -v s1="$store_after" 'BEGIN {
            split(r0, a, " "); split(r1, b, " "); split(s0, c, " "); split(s1, d, " ")
            if (b[2] - a[2] < events || d[2] - c[2] < events) {
                printf "FAILED: lag measured for %d and %d of %d events\n", b[2] - a[2], d[2] - c[2], events
                exit 1
            }
            printf "  mean receive lag: %.3f s, mean store lag: %.3f s\n",
                (b[1] - a[1]) / (b[2] - a[2]), (d[1] - c[1]) / (d[2] - c[2])
        }' || fail "the lag of each event must be measured"
    docker compose logs --no-log-prefix replay | grep -F 'Replay: sent' || true
}

stage_stop() {
    echo "== SIGTERM stops both programs cleanly and frees the partitions at once"
    local service code
    find_owner
    for service in processor collector; do
        docker compose stop -t 10 "$service"
        code=$(docker inspect -f '{{.State.ExitCode}}' "$(docker compose ps -aq "$service")")
        [[ "$code" == 0 ]] || fail "$service exited with $code after SIGTERM"
        echo "  $service exit code: $code"
    done
    docker compose start processor
    wait_for 10 "processor has its partitions back" has_new_consumer "$owner"
}

docker compose build collector
docker compose up -d --no-build

for stage in ${SMOKE_STAGES:-settings replay restart bad_rows lost_connection outage synthetic stop}; do
    "stage_$stage"
done
echo "All stages passed"
