"""
Analytics service for Meshtastic Mesh Health Web UI
"""

import logging
import time
import threading
from collections import defaultdict
from typing import Any

from psycopg2.extras import RealDictCursor

logger = logging.getLogger(__name__)

# NOTE: Lightweight, in-process cache so that repeated calls in a short period
# do not hit the database multiple times. This is intentionally simple to keep
# dependencies minimal; for a multi-process deployment a proper cache (e.g.
# Redis) should be used instead.


class AnalyticsService:
    """Service for analytics and statistical calculations."""

    # (gateway_id, from_node, hop_count) → (timestamp, data)
    _CACHE: dict[
        tuple[str | None, int | None, int | None], tuple[float, dict[str, Any]]
    ] = {}
    _CACHE_LOCKS = tuple(threading.Lock() for _ in range(32))
    _CACHE_TTL_SEC: int = 60  # one minute cache window

    @staticmethod
    def _normalize_voltage(raw_voltage: float) -> float:
        """Normalize telemetry voltage values to volts.

        Current telemetry values are in volts, but some legacy payloads may use
        millivolts. Keep typical battery voltages untouched and only scale down
        implausibly large values.
        """
        return raw_voltage / 1000.0 if raw_voltage > 100 else raw_voltage

    @staticmethod
    def _protobuf_field_value(message: Any, field_name: str) -> float | None:
        """Return a numeric protobuf field only when it is explicitly populated."""
        try:
            has_field = message.HasField(field_name)
        except (AttributeError, ValueError):
            has_field = hasattr(message, field_name)

        if not has_field:
            return None

        value = getattr(message, field_name, None)
        if value is None:
            return None

        try:
            return float(value)
        except (TypeError, ValueError):
            return None

    @staticmethod
    def _extract_power_metrics_voltage(power_metrics: Any) -> float | None:
        """Extract voltage from power metrics channel voltage fields.

        Some nodes with INA/current sensors do not populate device_metrics.voltage
        and instead report voltage under power_metrics.ch*_voltage. Use the first
        positive channel voltage as a fallback for the node voltage series.
        """
        channel_metrics = AnalyticsService._extract_power_metrics_channel_metrics(
            power_metrics
        )
        for field_name in ("ch1_voltage", "ch2_voltage", "ch3_voltage"):
            value = channel_metrics.get(field_name)
            if value is not None and value > 0:
                return value
        return None

    @staticmethod
    def _extract_power_metrics_channel_metrics(
        power_metrics: Any,
    ) -> dict[str, float]:
        """Extract per-channel voltage and current values from power metrics."""
        metrics: dict[str, float] = {}
        for channel in (1, 2, 3):
            voltage_field = f"ch{channel}_voltage"
            voltage = AnalyticsService._protobuf_field_value(
                power_metrics, voltage_field
            )
            if voltage is not None and voltage > 0:
                metrics[voltage_field] = AnalyticsService._normalize_voltage(voltage)

            current_field = f"ch{channel}_current"
            current = AnalyticsService._protobuf_field_value(
                power_metrics, current_field
            )
            if current is not None:
                metrics[current_field] = current

        return metrics

    @staticmethod
    def _decode_telemetry_payload(
        raw_payload: bytes | memoryview,
    ) -> dict[str, float]:
        """Decode a telemetry payload into metric values."""
        try:
            from meshtastic import telemetry_pb2
        except ImportError:
            logger.warning(
                "meshtastic protobuf not available, cannot decode telemetry"
            )
            return {}

        if isinstance(raw_payload, memoryview):
            raw_payload = bytes(raw_payload)
        if not isinstance(raw_payload, bytes):
            return {}

        telemetry = telemetry_pb2.Telemetry()
        try:
            telemetry.ParseFromString(raw_payload)
        except Exception as exc:
            logger.debug(f"Failed to decode telemetry payload: {exc}")
            return {}

        metrics: dict[str, float] = {}

        if telemetry.HasField("environment_metrics"):
            env_metrics = telemetry.environment_metrics
            if env_metrics.HasField("temperature"):
                metrics["temperature"] = float(env_metrics.temperature)
            if env_metrics.HasField("relative_humidity"):
                metrics["humidity"] = float(env_metrics.relative_humidity)
            if env_metrics.HasField("barometric_pressure"):
                metrics["pressure"] = float(env_metrics.barometric_pressure)

        if telemetry.HasField("device_metrics"):
            device_metrics = telemetry.device_metrics
            if device_metrics.HasField("battery_level"):
                metrics["battery_level"] = float(device_metrics.battery_level)
            if device_metrics.HasField("voltage"):
                metrics["voltage"] = AnalyticsService._normalize_voltage(
                    float(device_metrics.voltage)
                )

        if telemetry.HasField("power_metrics"):
            power_metrics = telemetry.power_metrics
            metrics.update(
                AnalyticsService._extract_power_metrics_channel_metrics(power_metrics)
            )
            if "voltage" not in metrics:
                voltage = AnalyticsService._extract_power_metrics_voltage(power_metrics)
                if voltage is not None:
                    metrics["voltage"] = voltage

        return metrics

    @staticmethod
    def get_node_telemetry_history(
        node_id: int,
        start_timestamp: float,
        end_timestamp: float,
        bucket_seconds: int | None = None,
    ) -> dict[str, Any]:
        """Get decoded telemetry history for a node."""
        from ..database.connection import get_db_connection, put_db_connection

        query = """
            SELECT
                ph.timestamp,
                ph.raw_payload
            FROM packet_history ph
            WHERE ph.from_node_id = %s
              AND ph.timestamp >= %s
              AND ph.timestamp <= %s
              AND ph.portnum_name = 'TELEMETRY_APP'
              AND ph.raw_payload IS NOT NULL
            ORDER BY ph.timestamp ASC
        """
        availability_query = """
            SELECT
                MIN(ph.timestamp) AS first_available,
                MAX(ph.timestamp) AS last_available
            FROM packet_history ph
            WHERE ph.from_node_id = %s
              AND ph.portnum_name = 'TELEMETRY_APP'
              AND ph.raw_payload IS NOT NULL
        """
        support_query = """
            SELECT
                ph.timestamp,
                ph.raw_payload
            FROM packet_history ph
            WHERE ph.from_node_id = %s
              AND ph.portnum_name = 'TELEMETRY_APP'
              AND ph.raw_payload IS NOT NULL
            ORDER BY ph.timestamp ASC
        """

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute(availability_query, (node_id,))
            availability_row = cursor.fetchone() or {}
            cursor.execute(support_query, (node_id,))
            support_rows = cursor.fetchall() or []
            cursor.execute(query, (node_id, start_timestamp, end_timestamp))
            rows = cursor.fetchall() or []
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        metric_keys = [
            "temperature",
            "humidity",
            "pressure",
            "battery_level",
            "voltage",
            "ch1_voltage",
            "ch2_voltage",
            "ch3_voltage",
            "ch1_current",
            "ch2_current",
            "ch3_current",
        ]
        series: dict[str, list[dict[str, float]]] = {key: [] for key in metric_keys}
        stats_totals: dict[str, dict[str, float]] = {
            key: {"sum": 0.0, "min": float("inf"), "max": float("-inf"), "count": 0}
            for key in metric_keys
        }

        metric_availability: dict[str, dict[str, float | bool | None]] = {
            key: {"supported": False, "first_seen": None, "last_seen": None}
            for key in metric_keys
        }
        for row in support_rows:
            raw_payload = row.get("raw_payload")
            if not raw_payload:
                continue

            metrics = AnalyticsService._decode_telemetry_payload(raw_payload)
            if not metrics:
                continue

            timestamp = float(row["timestamp"])
            for key in metrics.keys():
                if key not in metric_availability:
                    continue
                availability = metric_availability[key]
                availability["supported"] = True
                first_seen = availability["first_seen"]
                last_seen = availability["last_seen"]
                availability["first_seen"] = (
                    timestamp if first_seen is None else min(float(first_seen), timestamp)
                )
                availability["last_seen"] = (
                    timestamp if last_seen is None else max(float(last_seen), timestamp)
                )

        bucketed: dict[int, dict[str, dict[str, float]]] = {}

        for row in rows:
            raw_payload = row.get("raw_payload")
            if not raw_payload:
                continue

            metrics = AnalyticsService._decode_telemetry_payload(raw_payload)
            if not metrics:
                continue

            timestamp = float(row["timestamp"])

            for key, value in metrics.items():
                if key not in stats_totals:
                    continue
                stats = stats_totals[key]
                stats["sum"] += float(value)
                stats["count"] += 1
                stats["min"] = min(stats["min"], float(value))
                stats["max"] = max(stats["max"], float(value))

            if bucket_seconds:
                bucket_timestamp = int(timestamp // bucket_seconds * bucket_seconds)
                bucket_metrics = bucketed.setdefault(bucket_timestamp, {})
                for key, value in metrics.items():
                    bucket_entry = bucket_metrics.setdefault(
                        key, AnalyticsService._empty_bucket_entry()
                    )
                    AnalyticsService._add_bucket_value(bucket_entry, float(value))
            else:
                for key, value in metrics.items():
                    float_value = float(value)
                    series[key].append(
                        {
                            "timestamp": timestamp,
                            "value": float_value,
                            "avg": float_value,
                            "min": float_value,
                            "max": float_value,
                            "count": 1,
                        }
                    )

        if bucket_seconds:
            for bucket_timestamp in sorted(bucketed.keys()):
                metrics = bucketed[bucket_timestamp]
                for key, data in metrics.items():
                    if data["count"] <= 0:
                        continue
                    series[key].append(
                        AnalyticsService._bucket_point(float(bucket_timestamp), data)
                    )

        stats_summary: dict[str, dict[str, float | int | None]] = {}
        for key, stats in stats_totals.items():
            if stats["count"] > 0:
                stats_summary[key] = {
                    "avg": stats["sum"] / stats["count"],
                    "min": stats["min"],
                    "max": stats["max"],
                    "count": int(stats["count"]),
                }
            else:
                stats_summary[key] = {
                    "avg": None,
                    "min": None,
                    "max": None,
                    "count": 0,
                }

        first_available = availability_row.get("first_available")
        last_available = availability_row.get("last_available")

        return {
            "node_id": node_id,
            "from": start_timestamp,
            "to": end_timestamp,
            "bucket": bucket_seconds,
            "available_from": (
                float(first_available) if first_available is not None else None
            ),
            "available_to": float(last_available) if last_available is not None else None,
            "series": series,
            "stats": stats_summary,
            "metric_availability": metric_availability,
        }


    @staticmethod
    def _empty_bucket_entry() -> dict[str, float]:
        return {
            "sum": 0.0,
            "count": 0.0,
            "min": float("inf"),
            "max": float("-inf"),
        }

    @staticmethod
    def _add_bucket_value(bucket_entry: dict[str, float], value: float) -> None:
        bucket_entry["sum"] += value
        bucket_entry["count"] += 1
        bucket_entry["min"] = min(bucket_entry["min"], value)
        bucket_entry["max"] = max(bucket_entry["max"], value)

    @staticmethod
    def _bucket_point(timestamp: float, data: dict[str, float]) -> dict[str, float]:
        count = data["count"]
        avg = data["sum"] / count
        return {
            "timestamp": float(timestamp),
            "value": avg,
            "avg": avg,
            "min": data["min"],
            "max": data["max"],
            "count": int(count),
        }

    @staticmethod
    def get_analytics_data(
        gateway_id: str | None = None,
        from_node: int | None = None,
        hop_count: int | None = None,
        hours: int = 24,
    ) -> dict[str, Any]:
        """Get comprehensive analytics data for the dashboard with simple in-memory caching."""

        # Normalize hours to a sane range (1 hour to 7 days)
        if hours < 1:
            hours = 1
        if hours > 24 * 7:
            hours = 24 * 7

        cache_key = (gateway_id, from_node, hop_count, hours)
        lock_index = hash(cache_key) % len(AnalyticsService._CACHE_LOCKS)
        with AnalyticsService._CACHE_LOCKS[lock_index]:
            logger.debug("Analytics cache lookup key=%r", cache_key)
            now_ts = time.time()

            # Return cached value if still valid
            cached = AnalyticsService._CACHE.get(cache_key)
            if cached and (now_ts - cached[0] < AnalyticsService._CACHE_TTL_SEC):
                logger.info("Analytics cache HIT key=%r", cache_key)
                return cached[1]

            logger.info("Analytics cache MISS key=%r", cache_key)
            logger.info(
                "Computing analytics data (cache miss): gateway_id=%s, from_node=%s, hop_count=%s",
                gateway_id,
                from_node,
                hop_count,
            )

            try:
                # Build filters object
                filters: dict[str, Any] = {}
                if gateway_id:
                    filters["gateway_id"] = gateway_id
                if from_node:
                    filters["from_node"] = from_node
                if hop_count is not None:
                    filters["hop_count"] = hop_count

                since_timestamp = now_ts - hours * 3600
                seven_days_ago = now_ts - 7 * 24 * 3600

                def timed_stage(func, *args):
                    started = time.perf_counter()
                    try:
                        return func(*args)
                    finally:
                        logger.info(
                            "Analytics stage %s: %.3fs",
                            func.__name__,
                            time.perf_counter() - started,
                        )

                packet_stats = timed_stage(AnalyticsService._get_packet_statistics, filters, since_timestamp
                )
                node_stats = timed_stage(AnalyticsService._get_node_activity_statistics, filters, since_timestamp
                )
                signal_stats = timed_stage(AnalyticsService._get_signal_quality_statistics, filters, since_timestamp
                )
                temporal_stats = timed_stage(AnalyticsService._get_temporal_patterns, filters, since_timestamp, now_ts)
                top_nodes = timed_stage(AnalyticsService._get_top_active_nodes, filters, seven_days_ago)
                packet_types = timed_stage(AnalyticsService._get_packet_type_distribution, filters, since_timestamp
                )
                gateway_stats = timed_stage(AnalyticsService._get_gateway_distribution, filters, since_timestamp
                )

                result = {
                    "packet_statistics": packet_stats,
                    "node_statistics": node_stats,
                    "signal_quality": signal_stats,
                    "temporal_patterns": temporal_stats,
                    "top_nodes": top_nodes,
                    "packet_types": packet_types,
                    "gateway_distribution": gateway_stats,
                }

                # Save to cache
                AnalyticsService._CACHE[cache_key] = (time.time(), result)

                logger.info("Analytics data computed successfully (cached)")
                return result

            except Exception as e:
                logger.error(f"Error getting analytics data: {e}")
                raise

    @staticmethod
    def _get_packet_statistics(filters: dict, since_timestamp: float) -> dict[str, Any]:
        """Get basic packet statistics using optimized SQL query."""
        from ..database.connection import get_db_connection, put_db_connection

        # Build WHERE clause using psycopg2-style placeholders
        where_conditions: list[str] = ["timestamp >= %s"]
        params: list[Any] = [since_timestamp]

        if filters.get("gateway_id"):
            where_conditions.append("gateway_id = %s")
            params.append(filters["gateway_id"])

        if filters.get("from_node"):
            where_conditions.append("from_node_id = %s")
            params.append(filters["from_node"])

        if filters.get("hop_count") is not None:
            where_conditions.append("(hop_start - hop_limit) = %s")
            params.append(filters["hop_count"])

        where_clause = " AND ".join(where_conditions)

        query = f"""
            SELECT
                COUNT(*) as total_packets,
                SUM(CASE WHEN processed_successfully THEN 1 ELSE 0 END) as successful_packets,
                AVG(CASE WHEN payload_length IS NOT NULL AND payload_length > 0 THEN payload_length END) as avg_payload_size
            FROM packet_history
            WHERE {where_clause}
        """

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute(query, params)
            row = cursor.fetchone()
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        total_packets = row["total_packets"] or 0
        successful_packets = row["successful_packets"] or 0
        success_rate = (
            (successful_packets / total_packets * 100) if total_packets > 0 else 0
        )

        return {
            "total_packets": total_packets,
            "successful_packets": successful_packets,
            "failed_packets": total_packets - successful_packets,
            "success_rate": round(success_rate, 2),
            "average_payload_size": round(row["avg_payload_size"] or 0, 2),
        }

    @staticmethod
    def _get_node_activity_statistics(
        filters: dict, since_timestamp: float
    ) -> dict[str, Any]:
        """Get node activity statistics using optimized SQL query."""
        from ..database.connection import get_db_connection, put_db_connection

        conn = None
        cursor = None

        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            # Get total node count
            # Node counts are computed together below.

            # Build WHERE clause for packet filtering
            where_conditions: list[str] = [
                "timestamp >= %s",
                "timestamp <= %s",
            ]
            params: list[Any] = [since_timestamp, time.time()]

            if filters.get("gateway_id"):
                where_conditions.append("gateway_id = %s")
                params.append(filters["gateway_id"])

            if filters.get("from_node"):
                where_conditions.append("from_node_id = %s")
                params.append(filters["from_node"])

            if filters.get("hop_count") is not None:
                where_conditions.append("(hop_start - hop_limit) = %s")
                params.append(filters["hop_count"])

            where_clause = " AND ".join(where_conditions)

            # Get node activity distribution using SQL aggregation
            cursor.execute(
                f"""
                WITH node_activity AS (
                    SELECT
                        from_node_id,
                        COUNT(*) as packet_count
                    FROM packet_history
                    WHERE from_node_id IS NOT NULL AND {where_clause}
                    GROUP BY from_node_id
                )
                SELECT
                    COUNT(*) AS observed_active_nodes,
                    COUNT(ni.node_id) AS active_nodes,
                    (SELECT COUNT(*) FROM node_info) AS total_nodes,
                    SUM(CASE WHEN ni.node_id IS NOT NULL AND packet_count > 100 THEN 1 ELSE 0 END) as very_active,
                    SUM(CASE WHEN ni.node_id IS NOT NULL AND packet_count > 10 AND packet_count <= 100 THEN 1 ELSE 0 END) as moderately_active,
                    SUM(CASE WHEN ni.node_id IS NOT NULL AND packet_count >= 1 AND packet_count <= 10 THEN 1 ELSE 0 END) as lightly_active
                FROM node_activity
                LEFT JOIN node_info ni ON ni.node_id = node_activity.from_node_id
            """,
                params,
            )

            activity_row = cursor.fetchone()
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        total_nodes = activity_row["total_nodes"]
        observed_active_nodes = activity_row["observed_active_nodes"] or 0
        active_nodes = activity_row["active_nodes"] or 0
        inactive_nodes = total_nodes - active_nodes

        activity_ranges = {
            "very_active": activity_row["very_active"] or 0,
            "moderately_active": activity_row["moderately_active"] or 0,
            "lightly_active": activity_row["lightly_active"] or 0,
            "inactive": inactive_nodes,
        }

        return {
            "total_nodes": total_nodes,
            "active_nodes": active_nodes,
            "observed_active_nodes": observed_active_nodes,
            "unregistered_active_nodes": observed_active_nodes - active_nodes,
            "inactive_nodes": inactive_nodes,
            "activity_rate": round((active_nodes / total_nodes * 100), 2)
            if total_nodes > 0
            else 0,
            "activity_distribution": activity_ranges,
        }

    @staticmethod
    def _get_signal_quality_statistics(
        filters: dict, since_timestamp: float
    ) -> dict[str, Any]:
        """Get signal quality statistics using optimized SQL query."""
        from ..database.connection import get_db_connection, put_db_connection

        # Build WHERE clause
        where_conditions: list[str] = ["timestamp >= %s"]
        params: list[Any] = [since_timestamp]

        if filters.get("gateway_id"):
            where_conditions.append("gateway_id = %s")
            params.append(filters["gateway_id"])

        if filters.get("from_node"):
            where_conditions.append("from_node_id = %s")
            params.append(filters["from_node"])

        where_clause = " AND ".join(where_conditions)

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            # Get signal statistics using SQL aggregation
            cursor.execute(
                f"""
                SELECT
                    AVG(rssi) FILTER (WHERE rssi BETWEEN -150 AND -1) as avg_rssi,
                    AVG(snr) FILTER (WHERE rssi BETWEEN -150 AND -1 AND snr > '-Infinity'::double precision AND snr < 'Infinity'::double precision) as avg_snr,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1) as rssi_count,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND snr > '-Infinity'::double precision AND snr < 'Infinity'::double precision) as snr_count,
                    -- RSSI distribution
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND (rssi > -70)) as rssi_excellent,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND (rssi > -80 AND rssi <= -70)) as rssi_good,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND (rssi > -90 AND rssi <= -80)) as rssi_fair,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND (rssi <= -90)) as rssi_poor,
                    -- SNR distribution
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND snr > '-Infinity'::double precision AND snr < 'Infinity'::double precision AND (snr > 10)) as snr_excellent,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND snr > '-Infinity'::double precision AND snr < 'Infinity'::double precision AND (snr > 5 AND snr <= 10)) as snr_good,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND snr > '-Infinity'::double precision AND snr < 'Infinity'::double precision AND (snr > 0 AND snr <= 5)) as snr_fair,
                    COUNT(*) FILTER (WHERE rssi BETWEEN -150 AND -1 AND snr > '-Infinity'::double precision AND snr < 'Infinity'::double precision AND (snr <= 0)) as snr_poor
                FROM packet_history
                WHERE {where_clause}
            """,
                params,
            )

            row = cursor.fetchone()
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        if not row or (row["rssi_count"] == 0 and row["snr_count"] == 0):
            return {
                "avg_rssi": None,
                "avg_snr": None,
                "rssi_distribution": {},
                "snr_distribution": {},
                "total_measurements": 0,
            }

        rssi_distribution = {
            "excellent": row["rssi_excellent"] or 0,
            "good": row["rssi_good"] or 0,
            "fair": row["rssi_fair"] or 0,
            "poor": row["rssi_poor"] or 0,
        }

        snr_distribution = {
            "excellent": row["snr_excellent"] or 0,
            "good": row["snr_good"] or 0,
            "fair": row["snr_fair"] or 0,
            "poor": row["snr_poor"] or 0,
        }

        return {
            "avg_rssi": round(row["avg_rssi"], 2) if row["avg_rssi"] is not None else None,
            "avg_snr": round(row["avg_snr"], 2) if row["avg_snr"] is not None else None,
            "rssi_distribution": rssi_distribution,
            "snr_distribution": snr_distribution,
            "total_measurements": max(row["rssi_count"] or 0, row["snr_count"] or 0),
        }

    @staticmethod
    def _get_temporal_patterns(filters: dict, since_timestamp: float, end_timestamp: float | None = None) -> dict[str, Any]:
        """Get temporal patterns (hourly breakdown) efficiently using SQL aggregation."""

        from ..database.connection import get_db_connection, put_db_connection

        # Build WHERE clause similarly to PacketRepository but simplified (only params we care about)
        from math import ceil

        if end_timestamp is None:
            end_timestamp = time.time()

        where_conditions: list[str] = [
            "timestamp >= %s",
            "timestamp < %s",
        ]
        params: list[Any] = [
            since_timestamp,
            since_timestamp,
            end_timestamp,
        ]

        if filters.get("gateway_id"):
            where_conditions.append("gateway_id = %s")
            params.append(filters["gateway_id"])

        if filters.get("from_node"):
            where_conditions.append("from_node_id = %s")
            params.append(filters["from_node"])

        if filters.get("hop_count") is not None:
            where_conditions.append("(hop_start - hop_limit) = %s")
            params.append(filters["hop_count"])

        where_clause = " AND ".join(where_conditions)

        query = f"""
            SELECT
                FLOOR((timestamp - %s) / 3600)::integer AS bucket,
                to_char(to_timestamp(timestamp), 'HH24') AS hour,
                COUNT(*) AS total_packets,
                COUNT(*) FILTER (
                    WHERE hop_start BETWEEN 1 AND 7 AND hop_limit BETWEEN 0 AND hop_start
                      AND hop_start = hop_limit
                ) AS direct_packets,
                COUNT(*) FILTER (
                    WHERE hop_start BETWEEN 1 AND 7 AND hop_limit BETWEEN 0 AND hop_start
                      AND hop_start - hop_limit = 1
                ) AS single_hop_packets,
                COUNT(*) FILTER (
                    WHERE hop_start BETWEEN 1 AND 7 AND hop_limit BETWEEN 0 AND hop_start
                      AND hop_start - hop_limit >= 2
                ) AS multi_hop_packets,
                SUM(CASE WHEN processed_successfully = TRUE THEN 1 ELSE 0 END) AS successful_packets
            FROM packet_history
            WHERE {where_clause}
            GROUP BY bucket, hour
        """

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute(query, params)

            rows = cursor.fetchall()
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        hourly_counts: dict[int, int] = defaultdict(int)
        hourly_success: dict[int, int] = defaultdict(int)

        timeline_counts: dict[int, int] = defaultdict(int)
        timeline_success: dict[int, int] = defaultdict(int)

        for row in rows:
            hour = int(row["hour"])
            hourly_counts[hour] += row["total_packets"]
            timeline_counts[row["bucket"]] += row["total_packets"]
            hourly_success[hour] += row["successful_packets"]
            timeline_success[row["bucket"]] += row["successful_packets"]

        hourly_data: list[dict[str, Any]] = []
        for hour in range(24):
            count = hourly_counts.get(hour, 0)
            success = hourly_success.get(hour, 0)
            success_rate = (success / count * 100) if count > 0 else 0

            hourly_data.append(
                {
                    "hour": hour,
                    "total_packets": count,
                    "successful_packets": success,
                    "success_rate": round(success_rate, 2),
                }
            )

        # Determine peak and quiet hours if any packets exist
        peak_hour = (
            max(hourly_counts, key=lambda x: hourly_counts[x])
            if hourly_counts
            else None
        )
        quiet_hour = (
            min(hourly_counts, key=lambda x: hourly_counts[x])
            if hourly_counts
            else None
        )

        timeline = []
        bucket_count = max(
            0, ceil((end_timestamp - since_timestamp) / 3600)
        )

        for bucket in range(bucket_count):
            count = timeline_counts.get(bucket, 0)
            success = timeline_success.get(bucket, 0)

            timeline.append({
                "timestamp": since_timestamp + bucket * 3600,
                "total_packets": count,
                "successful_packets": success,
                "success_rate": round(
                    success * 100 / count, 2
                ) if count else 0,
            })

        direct = sum(
            row["direct_packets"] for row in rows
        )
        single = sum(
            row["single_hop_packets"] for row in rows
        )
        multi = sum(
            row["multi_hop_packets"] for row in rows
        )
        total = sum(
            row["total_packets"] for row in rows
        )

        return {
            "routing_distribution": {
                "direct": direct,
                "single_hop": single,
                "multi_hop": multi,
                "unknown": total - direct - single - multi,
            },
            "timeline": timeline,
            "hourly_breakdown": hourly_data,
            "peak_hour": peak_hour,
            "quiet_hour": quiet_hour,
        }

    @staticmethod
    def _get_top_active_nodes(
        filters: dict, since_timestamp: float
    ) -> list[dict[str, Any]]:
        """Get top active nodes by packet count."""
        from ..database.connection import get_db_connection, put_db_connection

        conn = None
        cursor = None
        try:
            where_conditions: list[str] = [
                "ph.timestamp >= %s",
                "ph.from_node_id IS NOT NULL",
            ]
            params: list[Any] = [since_timestamp]

            if filters.get("gateway_id"):
                where_conditions.append("ph.gateway_id = %s")
                params.append(filters["gateway_id"])

            where_clause = " AND ".join(where_conditions)

            query = f"""
                WITH top_nodes AS MATERIALIZED (
                    SELECT
                        ph.from_node_id AS node_id,
                        COUNT(*) AS packet_count,
                        AVG(CAST(ph.rssi AS FLOAT)) AS avg_rssi,
                        AVG(CAST(ph.snr AS FLOAT)) AS avg_snr,
                        MAX(ph.timestamp) AS last_seen
                    FROM packet_history ph
                    WHERE {where_clause}
                    GROUP BY ph.from_node_id
                    ORDER BY packet_count DESC, ph.from_node_id
                    LIMIT 10
                )
                SELECT
                    t.*,
                    ni.long_name,
                    ni.short_name,
                    ni.hw_model
                FROM top_nodes t
                LEFT JOIN node_info ni ON t.node_id = ni.node_id
                ORDER BY t.packet_count DESC, t.node_id
            """

            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            rows = None

            if not filters:
                try:
                    cursor.execute("""
                        SELECT to_regprocedure(
                            'public.malla_world_get_top_nodes(double precision)'
                        ) IS NOT NULL AS available
                    """)

                    if cursor.fetchone()["available"]:
                        try:
                            cursor.execute(
                                "SET LOCAL statement_timeout = '2s'"
                            )
                            cursor.execute(
                                "SET LOCAL lock_timeout = '250ms'"
                            )

                            cursor.execute("""
                                SELECT public.malla_world_refresh_node_hourly()
                                AS refreshed
                            """)

                            refreshed = cursor.fetchone()["refreshed"]
                            conn.commit()

                            logger.info(
                                "Analytics hourly refresh: %s",
                                refreshed,
                            )

                        except Exception:
                            conn.rollback()
                            logger.warning(
                                "Analytics hourly refresh deferred",
                                exc_info=True,
                            )

                        cursor.execute(
                            "SET LOCAL statement_timeout = '8s'"
                        )

                        cursor.execute("""
                            SELECT
                                t.*,
                                ni.long_name,
                                ni.short_name,
                                ni.hw_model
                            FROM public.malla_world_get_top_nodes(
                                %s::double precision
                            ) t
                            LEFT JOIN node_info ni USING (node_id)
                            ORDER BY t.packet_count DESC, t.node_id
                        """, [since_timestamp])

                        rows = cursor.fetchall() or []

                        logger.info(
                            "Analytics hourly aggregate HIT: %s nodes",
                            len(rows),
                        )

                except Exception:
                    conn.rollback()

                    logger.warning(
                        "Analytics hourly aggregate fallback",
                        exc_info=True,
                    )

            if rows is None:
                cursor.execute(query, params)
                rows = cursor.fetchall() or []
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        top_nodes: list[dict[str, Any]] = []
        for row in rows:
            node_id = row.get("node_id")
            display_name = row.get("long_name") or row.get("short_name")
            if not display_name and node_id is not None:
                display_name = f"!{node_id:08x}"
            top_nodes.append(
                {
                    "node_id": node_id,
                    "display_name": display_name,
                    "packet_count": row.get("packet_count", 0) or 0,
                    "avg_rssi": row.get("avg_rssi"),
                    "avg_snr": row.get("avg_snr"),
                    "last_seen": row.get("last_seen"),
                    "hw_model": row.get("hw_model"),
                }
            )

        return top_nodes

    @staticmethod
    def _get_node_rankings(
        filters: dict, since_timestamp: float, order: str = "DESC", limit: int = 10
    ) -> list[dict[str, Any]]:
        """Get ranked nodes by packet count (hottest or coldest)."""
        from ..database.connection import get_db_connection, put_db_connection

        conn = None
        cursor = None
        try:
            where_conditions: list[str] = [
                "ph.timestamp >= %s",
                "ph.from_node_id IS NOT NULL",
            ]
            params: list[Any] = [since_timestamp]

            if filters.get("gateway_id"):
                where_conditions.append("ph.gateway_id = %s")
                params.append(filters["gateway_id"])

            where_clause = " AND ".join(where_conditions)

            # For "coldest", we still want active nodes (count > 0), just the ones with fewest packets
            query = f"""
                SELECT
                    ph.from_node_id AS node_id,
                    MAX(ni.long_name) AS long_name,
                    MAX(ni.short_name) AS short_name,
                    MAX(ni.hw_model) AS hw_model,
                    COUNT(*) AS packet_count,
                    AVG(CAST(ph.rssi AS FLOAT)) AS avg_rssi,
                    AVG(CAST(ph.snr AS FLOAT)) AS avg_snr,
                    MAX(ph.timestamp) AS last_seen
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE {where_clause}
                GROUP BY ph.from_node_id
                HAVING COUNT(*) > 0
                ORDER BY packet_count {order}
                LIMIT %s
            """

            params.append(limit)

            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute(query, params)
            rows = cursor.fetchall() or []
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        ranked_nodes: list[dict[str, Any]] = []
        for row in rows:
            node_id = row.get("node_id")
            display_name = row.get("long_name") or row.get("short_name")
            if not display_name and node_id is not None:
                display_name = f"!{node_id:08x}"
            ranked_nodes.append(
                {
                    "node_id": node_id,
                    "display_name": display_name,
                    "packet_count": row.get("packet_count", 0) or 0,
                    "avg_rssi": row.get("avg_rssi"),
                    "avg_snr": row.get("avg_snr"),
                    "last_seen": row.get("last_seen"),
                    "hw_model": row.get("hw_model"),
                }
            )

        return ranked_nodes

    @staticmethod
    def _get_node_temperature_rankings(
        filters: dict, since_timestamp: float, order: str = "DESC", limit: int = 10
    ) -> list[dict[str, Any]]:
        """Get ranked nodes by temperature telemetry (hottest or coldest).

        Preference order:
        1. Use node_telemetry_latest if it has any recent rows.
        2. Fallback to decoding TELEMETRY_APP packets from packet_history.
        """
        from ..database.connection import get_db_connection, put_db_connection

        conn = None
        cursor = None
        ranked_nodes: list[dict[str, Any]] = []

        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            # First try node_telemetry_latest for recent data
            # Convert Unix timestamp to PostgreSQL timestamp for comparison
            where_clauses: list[str] = ["ntl.last_updated >= to_timestamp(%s)"]
            params: list[Any] = [since_timestamp]

            if filters.get("gateway_id"):
                # Join packet_history to infer gateway for latest samples
                where_clauses.append(
                    "EXISTS (SELECT 1 FROM packet_history ph "
                    "WHERE ph.from_node_id = ntl.node_id "
                    "AND ph.gateway_id = %s "
                    "AND ph.timestamp >= %s)"
                )
                params.extend([filters["gateway_id"], since_timestamp])

            where_sql = " AND ".join(where_clauses)

            cursor.execute(
                f"""
                SELECT
                    ntl.node_id,
                    ntl.temperature,
                    EXTRACT(EPOCH FROM ntl.last_updated) AS last_seen,
                    ni.long_name,
                    ni.short_name,
                    ni.hw_model
                FROM node_telemetry_latest ntl
                LEFT JOIN node_info ni ON ntl.node_id = ni.node_id
                WHERE {where_sql} AND ntl.temperature IS NOT NULL
                ORDER BY ntl.temperature {"DESC" if order == "DESC" else "ASC"}
                LIMIT %s
                """,
                (*params, limit),
            )
            rows = cursor.fetchall() or []

            if rows:
                for row in rows:
                    node_id = row.get("node_id")
                    if node_id is None:
                        continue
                    display_name = row.get("long_name") or row.get("short_name")
                    if not display_name:
                        display_name = f"!{node_id:08x}"
                    last_seen = row.get("last_seen")
                    ranked_nodes.append(
                        {
                            "node_id": node_id,
                            "display_name": display_name,
                            "temperature": round(row.get("temperature") or 0.0, 1),
                            "temperature_count": 1,
                            "last_seen": float(last_seen)
                            if last_seen is not None
                            else None,
                            "hw_model": row.get("hw_model"),
                        }
                    )
                return ranked_nodes

            # Fallback: decode telemetry from packet_history as before
            try:
                from meshtastic import telemetry_pb2
            except ImportError:
                logger.warning(
                    "meshtastic protobuf not available, cannot decode telemetry"
                )
                return []

            where_conditions: list[str] = [
                "ph.timestamp >= %s",
                "ph.from_node_id IS NOT NULL",
                "ph.portnum_name = 'TELEMETRY_APP'",
                "ph.raw_payload IS NOT NULL",
            ]
            params = [since_timestamp]

            if filters.get("gateway_id"):
                where_conditions.append("ph.gateway_id = %s")
                params.append(filters["gateway_id"])

            where_clause = " AND ".join(where_conditions)

            query = f"""
                SELECT
                    ph.from_node_id AS node_id,
                    ph.raw_payload,
                    ph.timestamp,
                    MAX(ni.long_name) AS long_name,
                    MAX(ni.short_name) AS short_name,
                    MAX(ni.hw_model) AS hw_model
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE {where_clause}
                GROUP BY ph.from_node_id, ph.raw_payload, ph.timestamp
                ORDER BY ph.timestamp DESC
            """

            cursor.execute(query, params)
            rows = cursor.fetchall() or []

            logger.info(f"Temperature rankings: Fetched {len(rows)} telemetry packets")

            node_temperatures: dict[int, list[float]] = {}
            node_info: dict[int, dict[str, Any]] = {}
            node_last_seen: dict[int, float] = {}
            decode_success_count = 0
            decode_fail_count = 0
            temperature_found_count = 0

            for row in rows:
                node_id = row.get("node_id")
                if not node_id:
                    continue
                timestamp = row.get("timestamp")
                if timestamp is not None:
                    node_last_seen[node_id] = max(
                        float(timestamp),
                        node_last_seen.get(node_id, float("-inf")),
                    )

                if node_id not in node_info:
                    node_info[node_id] = {
                        "long_name": row.get("long_name"),
                        "short_name": row.get("short_name"),
                        "hw_model": row.get("hw_model"),
                    }

                raw_payload = row.get("raw_payload")
                if not raw_payload:
                    continue

                try:
                    # Convert memoryview to bytes if needed
                    if isinstance(raw_payload, memoryview):
                        raw_payload = bytes(raw_payload)
                    elif not isinstance(raw_payload, bytes):
                        continue

                    telemetry = telemetry_pb2.Telemetry()
                    telemetry.ParseFromString(raw_payload)
                    decode_success_count += 1

                    if telemetry.HasField("environment_metrics"):
                        env_metrics = telemetry.environment_metrics
                        if env_metrics.HasField("temperature"):
                            temp = env_metrics.temperature
                            temperature_found_count += 1
                            node_temperatures.setdefault(node_id, []).append(temp)
                except Exception as e:
                    decode_fail_count += 1
                    logger.debug(f"Failed to decode telemetry for node {node_id}: {e}")
                    continue

            logger.info(
                f"Temperature rankings: Decoded {decode_success_count}/{len(rows)} packets, "
                f"found {temperature_found_count} with temperature data, "
                f"{decode_fail_count} decode failures, "
                f"{len(node_temperatures)} nodes with temperature"
            )

            node_avg_temps: list[tuple[int, float]] = []
            for node_id, temps in node_temperatures.items():
                if temps:
                    avg_temp = sum(temps) / len(temps)
                    node_avg_temps.append((node_id, avg_temp))

            node_avg_temps.sort(key=lambda x: x[1], reverse=(order == "DESC"))

            for node_id, avg_temp in node_avg_temps[:limit]:
                info = node_info.get(node_id, {})
                display_name = info.get("long_name") or info.get("short_name")
                if not display_name and node_id is not None:
                    display_name = f"!{node_id:08x}"

                ranked_nodes.append(
                    {
                        "node_id": node_id,
                        "display_name": display_name,
                        "temperature": round(avg_temp, 1),
                        "temperature_count": len(node_temperatures[node_id]),
                        "last_seen": node_last_seen.get(node_id),
                        "hw_model": info.get("hw_model"),
                    }
                )

        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        return ranked_nodes

    @staticmethod
    def _get_node_telemetry_rankings(
        filters: dict,
        since_timestamp: float,
        metric_type: str,
        order: str = "DESC",
        limit: int = 10,
    ) -> list[dict[str, Any]]:
        """Get ranked nodes by telemetry metric (battery, humidity, voltage).

        Preference order:
        1. Use node_telemetry_latest if it has any recent rows for the metric.
        2. Fallback to decoding TELEMETRY_APP packets from packet_history.
        """
        from ..database.connection import get_db_connection, put_db_connection

        conn = None
        cursor = None
        ranked_nodes: list[dict[str, Any]] = []

        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            # Map metric_type to column in node_telemetry_latest
            metric_column_map = {
                "battery": "battery_level",
                "humidity": "humidity",
                "voltage": "voltage",
            }
            column = metric_column_map.get(metric_type)

            if column:
                where_clauses: list[str] = [
                    "ntl.last_updated >= to_timestamp(%s)",
                    f"ntl.{column} IS NOT NULL",
                ]
                params: list[Any] = [since_timestamp]

                if filters.get("gateway_id"):
                    where_clauses.append(
                        "EXISTS (SELECT 1 FROM packet_history ph "
                        "WHERE ph.from_node_id = ntl.node_id "
                        "AND ph.gateway_id = %s "
                        "AND ph.timestamp >= %s)"
                    )
                    params.extend([filters["gateway_id"], since_timestamp])

                where_sql = " AND ".join(where_clauses)

                cursor.execute(
                    f"""
                    SELECT
                        ntl.node_id,
                        ntl.{column} AS metric_value,
                        ntl.last_updated,
                        ni.long_name,
                        ni.short_name,
                        ni.hw_model
                    FROM node_telemetry_latest ntl
                    LEFT JOIN node_info ni ON ntl.node_id = ni.node_id
                    WHERE {where_sql}
                    ORDER BY ntl.{column} {"DESC" if order == "DESC" else "ASC"}
                    LIMIT %s
                    """,
                    (*params, limit),
                )
                rows = cursor.fetchall() or []

                if rows:
                    for row in rows:
                        node_id = row.get("node_id")
                        if node_id is None:
                            continue
                        display_name = row.get("long_name") or row.get("short_name")
                        if not display_name:
                            display_name = f"!{node_id:08x}"

                        value = row.get("metric_value")
                        if value is None:
                            continue

                        rounded = (
                            round(float(value), 2)
                            if metric_type == "voltage"
                            else round(float(value), 1)
                        )

                        ranked_nodes.append(
                            {
                                "node_id": node_id,
                                "display_name": display_name,
                                "metric_value": rounded,
                                "metric_count": 1,
                                "hw_model": row.get("hw_model"),
                            }
                        )

                    return ranked_nodes

            # Fallback: decode telemetry from packet_history
            try:
                from meshtastic import telemetry_pb2
            except ImportError:
                logger.warning(
                    "meshtastic protobuf not available, cannot decode telemetry"
                )
                return []

            where_conditions: list[str] = [
                "ph.timestamp >= %s",
                "ph.from_node_id IS NOT NULL",
                "ph.portnum_name = 'TELEMETRY_APP'",
                "ph.raw_payload IS NOT NULL",
            ]
            params = [since_timestamp]

            if filters.get("gateway_id"):
                where_conditions.append("ph.gateway_id = %s")
                params.append(filters["gateway_id"])

            where_clause = " AND ".join(where_conditions)

            query = f"""
                SELECT
                    ph.from_node_id AS node_id,
                    ph.raw_payload,
                    ph.timestamp,
                    ni.long_name,
                    ni.short_name,
                    ni.hw_model
                FROM packet_history ph
                LEFT JOIN node_info ni ON ph.from_node_id = ni.node_id
                WHERE {where_clause}
                ORDER BY ph.timestamp DESC
            """

            cursor.execute(query, params)
            rows = cursor.fetchall() or []

            node_metrics: dict[int, list[float]] = {}
            node_info: dict[int, dict[str, Any]] = {}

            for row in rows:
                node_id = row.get("node_id")
                if not node_id:
                    continue

                if node_id not in node_info:
                    node_info[node_id] = {
                        "long_name": row.get("long_name"),
                        "short_name": row.get("short_name"),
                        "hw_model": row.get("hw_model"),
                    }

                raw_payload = row.get("raw_payload")
                if not raw_payload:
                    continue

                try:
                    telemetry = telemetry_pb2.Telemetry()
                    if isinstance(raw_payload, bytes):
                        telemetry.ParseFromString(raw_payload)
                    elif isinstance(raw_payload, memoryview):
                        telemetry.ParseFromString(bytes(raw_payload))
                    else:
                        continue

                    metric_value = None
                    if metric_type == "battery" and telemetry.HasField(
                        "device_metrics"
                    ):
                        device_metrics = telemetry.device_metrics
                        if device_metrics.HasField("battery_level"):
                            metric_value = device_metrics.battery_level
                    elif metric_type == "voltage":
                        if telemetry.HasField("device_metrics"):
                            device_metrics = telemetry.device_metrics
                            if device_metrics.HasField("voltage"):
                                metric_value = AnalyticsService._normalize_voltage(
                                    float(device_metrics.voltage)
                                )
                        if metric_value is None and telemetry.HasField("power_metrics"):
                            metric_value = AnalyticsService._extract_power_metrics_voltage(
                                telemetry.power_metrics
                            )
                    elif metric_type == "humidity" and telemetry.HasField(
                        "environment_metrics"
                    ):
                        env_metrics = telemetry.environment_metrics
                        if env_metrics.HasField("relative_humidity"):
                            metric_value = env_metrics.relative_humidity

                    if metric_value is not None:
                        node_metrics.setdefault(node_id, []).append(float(metric_value))
                except Exception as e:
                    logger.warning(
                        f"Failed to decode telemetry for node {node_id} (type={metric_type}): {e}"
                    )
                    continue

            node_avg_metrics: list[tuple[int, float]] = []

            for node_id, values in node_metrics.items():
                if values:
                    avg_value = sum(values) / len(values)
                    node_avg_metrics.append((node_id, avg_value))

            node_avg_metrics.sort(key=lambda x: x[1], reverse=(order == "DESC"))

            for node_id, avg_value in node_avg_metrics[:limit]:
                info = node_info.get(node_id, {})
                display_name = info.get("long_name") or info.get("short_name")
                if not display_name and node_id is not None:
                    display_name = f"!{node_id:08x}"

                ranked_nodes.append(
                    {
                        "node_id": node_id,
                        "display_name": display_name,
                        "metric_value": round(avg_value, 2)
                        if metric_type == "voltage"
                        else round(avg_value, 1),
                        "metric_count": len(node_metrics[node_id]),
                        "hw_model": info.get("hw_model"),
                    }
                )

        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        return ranked_nodes

    @staticmethod
    def _get_channel_utilization(
        filters: dict, since_timestamp: float
    ) -> dict[str, Any]:
        """Get channel utilization metrics (bytes/packets per hour)."""
        from ..database.connection import get_db_connection, put_db_connection

        where_conditions: list[str] = ["timestamp >= %s"]
        params: list[Any] = [since_timestamp]

        if filters.get("gateway_id"):
            where_conditions.append("gateway_id = %s")
            params.append(filters["gateway_id"])

        where_clause = " AND ".join(where_conditions)

        query = f"""
            SELECT
                to_char(to_timestamp(timestamp), 'HH24') AS hour,
                COUNT(*) AS packet_count,
                SUM(COALESCE(payload_length, 0)) AS total_bytes
            FROM packet_history
            WHERE {where_clause}
            GROUP BY hour
            ORDER BY hour
        """

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)
            cursor.execute(query, params)
            rows = cursor.fetchall()
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        utilization_data = []
        for row in rows:
            utilization_data.append(
                {
                    "hour": int(row["hour"]),
                    "packet_count": row["packet_count"],
                    "total_bytes": row["total_bytes"] or 0,
                }
            )

        return {"hourly_utilization": utilization_data}

    @staticmethod
    def _get_packet_type_distribution(
        filters: dict, since_timestamp: float
    ) -> list[dict[str, Any]]:
        """Get distribution of packet types using optimized SQL query."""
        from ..database.connection import get_db_connection, put_db_connection

        # Build WHERE clause
        where_conditions: list[str] = ["timestamp >= %s", "portnum_name IS NOT NULL"]
        params: list[Any] = [since_timestamp]

        if filters.get("gateway_id"):
            where_conditions.append("gateway_id = %s")
            params.append(filters["gateway_id"])

        if filters.get("from_node"):
            where_conditions.append("from_node_id = %s")
            params.append(filters["from_node"])

        where_clause = " AND ".join(where_conditions)

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            # Get packet type distribution with percentages
            cursor.execute(
                f"""
                WITH type_counts AS (
                    SELECT
                        portnum_name,
                        COUNT(*) as count
                    FROM packet_history
                    WHERE {where_clause}
                    GROUP BY portnum_name
                ),
                total_count AS (
                    SELECT SUM(count) as total FROM type_counts
                )
                SELECT
                    tc.portnum_name,
                    tc.count,
                    ROUND(tc.count * 100.0 / t.total, 2) as percentage
                FROM type_counts tc, total_count t
                ORDER BY tc.count DESC
                LIMIT 15
            """,
                params,
            )

            packet_types = [dict(row) for row in cursor.fetchall()]
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        return packet_types

    @staticmethod
    def _get_gateway_distribution(
        filters: dict, since_timestamp: float
    ) -> list[dict[str, Any]]:
        """Get distribution of packets by gateway using optimized SQL query."""
        from ..database.connection import get_db_connection, put_db_connection
        from ..utils.node_utils import convert_node_id, get_bulk_node_names

        # Build WHERE clause (excluding gateway_id filter since we're analyzing gateways)
        where_conditions: list[str] = ["timestamp >= %s"]
        params: list[Any] = [since_timestamp]

        if filters.get("from_node"):
            where_conditions.append("from_node_id = %s")
            params.append(filters["from_node"])

        where_clause = " AND ".join(where_conditions)

        conn = None
        cursor = None
        try:
            conn = get_db_connection()
            cursor = conn.cursor(cursor_factory=RealDictCursor)

            # Get gateway distribution with success rates and percentages
            cursor.execute(
                f"""
                WITH gateway_stats AS (
                    SELECT
                        COALESCE(gateway_id, 'Unknown') as gateway_id,
                        COUNT(*) as total_packets,
                        SUM(CASE WHEN processed_successfully THEN 1 ELSE 0 END) as successful_packets
                    FROM packet_history
                    WHERE {where_clause}
                    GROUP BY gateway_id
                ),
                total_count AS (
                    SELECT SUM(total_packets) as total FROM gateway_stats
                )
                SELECT
                    gs.gateway_id,
                    gs.total_packets,
                    gs.successful_packets,
                    ROUND(gs.successful_packets * 100.0 / gs.total_packets, 2) as success_rate,
                    ROUND(gs.total_packets * 100.0 / t.total, 2) as percentage_of_total
                FROM gateway_stats gs, total_count t
                ORDER BY gs.total_packets DESC
                LIMIT 20
            """,
                params,
            )

            gateway_stats = [dict(row) for row in cursor.fetchall()]

            gateway_node_ids: list[int] = []
            for stat in gateway_stats:
                gateway_id = stat.get("gateway_id")
                if not isinstance(gateway_id, str) or not gateway_id.startswith("!"):
                    continue

                try:
                    gateway_node_ids.append(convert_node_id(gateway_id))
                except (TypeError, ValueError):
                    continue

            node_names = get_bulk_node_names(gateway_node_ids) if gateway_node_ids else {}

            for stat in gateway_stats:
                gateway_id = stat.get("gateway_id")
                if not isinstance(gateway_id, str):
                    stat["display_name"] = "Unknown"
                    continue

                if not gateway_id.startswith("!"):
                    stat["display_name"] = gateway_id
                    continue

                try:
                    gateway_node_id = convert_node_id(gateway_id)
                except (TypeError, ValueError):
                    stat["display_name"] = gateway_id
                    continue

                node_name = node_names.get(gateway_node_id)
                if node_name and node_name != gateway_id:
                    stat["node_name"] = node_name
                    stat["display_name"] = f"{node_name} ({gateway_id})"
                else:
                    stat["display_name"] = gateway_id
        finally:
            if cursor:
                cursor.close()
            if conn:
                try:
                    put_db_connection(conn)
                except Exception:
                    try:
                        conn.close()
                    except Exception:
                        pass

        return gateway_stats
