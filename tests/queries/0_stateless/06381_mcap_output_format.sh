#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DATA_DIR="$CUR_DIR/data_mcap"
TMP_DIR="$CLICKHOUSE_TMP/${CLICKHOUSE_TEST_UNIQUE_NAME}_mcap"
trap 'rm -rf "$TMP_DIR"' EXIT
mkdir -p "$TMP_DIR"

COLUMNS="topic, log_time, publish_time, sequence, data, message_encoding, schema_name, schema_encoding, schema_data, channel_metadata"

# Prints the number of rows and the hash of the rows in their order.
function rows()
{
    $CLICKHOUSE_LOCAL --max_threads 1 -q "SELECT count(), cityHash64(groupArray(cityHash64($COLUMNS))) FROM file('$1', MCAP) FORMAT TSV"
}

echo "=== a file that is written has the messages of its source in the same order ==="
for name in zstd lz4 uncompressed unchunked no_summary attachments cli_zstd cli_lz4 padded unused_channel repeated_channel large_messages ros2 empty; do
    $CLICKHOUSE_LOCAL --max_threads 1 -q "SELECT * FROM file('$DATA_DIR/$name.mcap', MCAP) INTO OUTFILE '$TMP_DIR/$name.mcap' FORMAT MCAP"
    if [ "$(rows "$DATA_DIR/$name.mcap")" == "$(rows "$TMP_DIR/$name.mcap")" ]; then
        echo "$name: equal, $(rows "$TMP_DIR/$name.mcap" | cut -f1) rows"
    else
        echo "$name: source $(rows "$DATA_DIR/$name.mcap"), written $(rows "$TMP_DIR/$name.mcap")"
    fi
done

echo "=== the summary section of a written file ==="
$CLICKHOUSE_LOCAL --session_timezone UTC -q "
    SELECT
        startsWith(library, 'ClickHouse') AS library_is_clickhouse, profile, num_messages, num_chunks, message_start_time, message_end_time,
        arrayMap(c -> (c.id, c.topic, c.schema_id, c.message_encoding, c.num_messages), channels) AS channels,
        arrayMap(s -> (s.id, s.name, s.encoding, length(s.data)), schemas) AS schemas,
        arrayMap(c -> (c.message_start_time, c.message_end_time, c.compression, c.uncompressed_size, c.channel_ids), chunks) AS chunks
    FROM file('$TMP_DIR/zstd.mcap', MCAPMetadata) FORMAT Vertical"

echo "=== the decoded messages of a written file ==="
$CLICKHOUSE_LOCAL --max_threads 1 -q "
    SELECT (SELECT sum(cityHash64(toJSONString(message))) FROM file('$DATA_DIR/ros2.mcap', MCAP))
        = (SELECT sum(cityHash64(toJSONString(message))) FROM file('$TMP_DIR/ros2.mcap', MCAP))"

echo "=== the compression and the size of a chunk ==="
for method in zstd lz4 none; do
    $CLICKHOUSE_LOCAL --max_threads 1 --output_format_mcap_compression_method "$method" --output_format_mcap_chunk_size 300 -q "
        SELECT $COLUMNS FROM file('$DATA_DIR/zstd.mcap', MCAP) INTO OUTFILE '$TMP_DIR/small_$method.mcap' FORMAT MCAP"
    $CLICKHOUSE_LOCAL -q "
        SELECT '$method', num_chunks, arrayDistinct(chunks.compression), arrayMax(chunks.uncompressed_size) < 1000
        FROM file('$TMP_DIR/small_$method.mcap', MCAPMetadata) FORMAT TSV"
    [ "$(rows "$DATA_DIR/zstd.mcap")" == "$(rows "$TMP_DIR/small_$method.mcap")" ] && echo "equal"
done

echo "=== the index of chunks and the message indexes of a written file are used ==="
$CLICKHOUSE_LOCAL --session_timezone UTC --max_threads 1 -q "
    SELECT count(), sum(length(data)) FROM file('$TMP_DIR/small_none.mcap', MCAP) WHERE log_time >= '2026-01-01 00:00:00.020' AND topic = '/pose';
    SELECT 'chunks read', sumIf(value, event = 'MCAPReadChunks'), 'skipped', sumIf(value, event = 'MCAPPrunedChunks') FROM system.events FORMAT TSV"
$CLICKHOUSE_LOCAL --max_threads 1 -q "
    SELECT count(), uniqExact(topic) FROM file('$TMP_DIR/small_none.mcap', MCAP);
    SELECT 'from the message index', sumIf(value, event = 'MCAPReadMessageIndexes') > 0 FROM system.events FORMAT TSV"

echo "=== only the required columns ==="
$CLICKHOUSE_LOCAL --session_timezone UTC -q "
    SELECT 'topic ' || toString(number % 2) AS topic, toDateTime64('2026-01-01 00:00:00', 3) + number AS log_time, 'message ' || toString(number) AS data
    FROM numbers(4) INTO OUTFILE '$TMP_DIR/required.mcap' FORMAT MCAP"
$CLICKHOUSE_LOCAL --session_timezone UTC -q "SELECT * EXCEPT message FROM file('$TMP_DIR/required.mcap', MCAP) ORDER BY log_time FORMAT TSV"

echo "=== a table function writes a file ==="
$CLICKHOUSE_LOCAL -q "INSERT INTO FUNCTION file('$TMP_DIR/inserted.mcap', MCAP) SELECT * FROM file('$DATA_DIR/lz4.mcap', MCAP)"
[ "$(rows "$DATA_DIR/lz4.mcap")" == "$(rows "$TMP_DIR/inserted.mcap")" ] && echo "equal"

echo "=== a result without rows ==="
$CLICKHOUSE_LOCAL -q "SELECT $COLUMNS FROM file('$DATA_DIR/zstd.mcap', MCAP) WHERE topic = 'none' INTO OUTFILE '$TMP_DIR/no_rows.mcap' FORMAT MCAP"
$CLICKHOUSE_LOCAL -q "SELECT num_messages, num_chunks, length(channels), length(schemas), (SELECT count() FROM file('$TMP_DIR/no_rows.mcap', MCAP)) FROM file('$TMP_DIR/no_rows.mcap', MCAPMetadata) FORMAT TSV"

echo "=== errors ==="
function error()
{
    $CLICKHOUSE_LOCAL -q "$1 FORMAT MCAP" 2>&1 | grep -a -o -E 'BAD_ARGUMENTS|VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE' | head -1
}

error "SELECT 'a' AS topic, now64(9) AS log_time"
error "SELECT 'a' AS topic, toUInt64(1) AS log_time, 'b' AS data"
error "SELECT 1 AS topic, now64(9) AS log_time, 'b' AS data"
error "SELECT 'a' AS topic, now64(9) AS log_time, 'b' AS data, 'c' AS sequence"
error "SELECT 'a' AS topic, toDateTime64('1960-01-01 00:00:00', 9, 'UTC') AS log_time, 'b' AS data"
error "SELECT 'a' AS topic, now64(9) AS log_time, 'b' AS data SETTINGS output_format_mcap_compression_method = 'gzip'"
