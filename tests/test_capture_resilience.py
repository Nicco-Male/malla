import os
import unittest
from unittest.mock import Mock, call, patch

from malla import mqtt_capture
from malla.database import connection
from malla.exceptions import DatabaseError


class CaptureResilienceTests(unittest.TestCase):
    def test_non_root(self):
        self.assertNotEqual(os.getuid(), 0)

    def test_mqtt_loop_failure(self):
        client = Mock()
        client.loop_forever.side_effect = DatabaseError(
            "Simulated PostgreSQL outage"
        )
        gauge = Mock()

        stats = {
            "total_nodes": 0,
            "total_packets": 0,
            "active_nodes_24h": 0,
        }

        with (
            patch.object(mqtt_capture.mqtt, "Client", return_value=client),
            patch.object(mqtt_capture, "load_node_cache"),
            patch.object(mqtt_capture, "get_node_statistics", return_value=stats),
            patch.object(mqtt_capture, "METRICS_ENABLED", True),
            patch.object(mqtt_capture, "start_http_server"),
            patch.object(mqtt_capture, "DATA_RETENTION_HOURS", 0),
            patch.object(mqtt_capture, "cleanup_thread", None),
            patch("prometheus_client.Gauge", return_value=gauge),
            patch.object(mqtt_capture.time, "sleep", side_effect=AssertionError(
                "Unsupervised MQTT loop"
            )),
        ):
            with self.assertRaisesRegex(RuntimeError, "MQTT loop stopped"):
                mqtt_capture.main()

        client.disconnect.assert_called_once()
        self.assertEqual(gauge.set.call_args_list, [call(1), call(0)])

    def test_closed_connection_released(self):
        conn = Mock()
        conn.closed = 1
        pool = Mock()

        with patch.object(connection, "_connection_pool", pool):
            connection.put_db_connection(conn)

        pool.putconn.assert_called_once_with(conn, close=True)

    def test_failed_rollback_released(self):
        conn = Mock()
        conn.closed = 0
        conn.rollback.side_effect = RuntimeError("Connection lost")
        pool = Mock()

        with patch.object(connection, "_connection_pool", pool):
            connection.put_db_connection(conn)

        pool.putconn.assert_called_once_with(conn, close=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
