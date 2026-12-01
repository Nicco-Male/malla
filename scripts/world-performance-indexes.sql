CREATE INDEX CONCURRENTLY IF NOT EXISTS
    idx_packet_history_position_lookup
ON packet_history (from_node_id, timestamp DESC)
WHERE portnum IN (3, 73)
AND raw_payload IS NOT NULL
AND from_node_id IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS
    idx_packet_history_portnum_position
ON packet_history (portnum, timestamp DESC)
WHERE portnum IN (3, 73)
AND raw_payload IS NOT NULL;

CREATE INDEX CONCURRENTLY IF NOT EXISTS
    idx_packet_history_traceroute_success_time
ON packet_history (timestamp DESC)
WHERE portnum_name = 'TRACEROUTE_APP'
AND processed_successfully = TRUE;

CREATE INDEX CONCURRENTLY IF NOT EXISTS
    idx_packet_history_rf_links_cover
ON packet_history (timestamp, from_node_id, gateway_id)
INCLUDE (rssi, snr)
WHERE from_node_id IS NOT NULL
AND gateway_id IS NOT NULL
AND hop_start IS NOT NULL
AND hop_limit IS NOT NULL
AND hop_start = hop_limit;
