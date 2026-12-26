import unittest
from unittest.mock import Mock, patch

import mysql.connector

import import_time_zone_info as tz


class TimeZoneImportTest(unittest.TestCase):
    def setUp(self):
        self.importer = tz.TimeZoneInfoImporter()
        self.importer.cur = Mock()
        self.importer.expect_count = [1, 2, 3, 4]
        self.importer.tz_version_sql_list = ["version update"]

    def test_counts_must_match_before_updating_version(self):
        self.importer.cur.fetchone.side_effect = [(1,), (2,), (0,), (4,)]
        with self.assertRaisesRegex(ValueError, "count"):
            self.importer.check_result()
        self.assertEqual(self.importer.cur.execute.call_count, 4)

    def test_matching_counts_update_version(self):
        self.importer.cur.fetchone.side_effect = [(1,), (2,), (3,), (4,)]
        self.importer.check_result()
        self.importer.cur.execute.assert_called_with(self.importer.tz_version_sql_list[0])

    @patch.object(tz.TimeZoneInfoImporter, "get_args")
    @patch.object(tz.TimeZoneInfoImporter, "connect_server")
    def test_connection_failure_returns_nonzero(self, connect, get_args):
        connect.side_effect = mysql.connector.Error("connection failed")
        self.assertEqual(tz.main(), 1)


if __name__ == "__main__":
    unittest.main()
