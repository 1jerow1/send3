import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import proxy_archive
from proxies import PROXY_CAPACITY_EXCEEDED, ProxyPins, load_proxies


class ProxyArchiveTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.source = root / "client"
        self.autosender = root / "autosenderNoPrem"
        self.archive = root / "no_premium_sessions" / "proxies.txt"
        self.source.mkdir()
        self.autosender.mkdir()
        self.pool = self.source / "proxies.txt"
        self.pins = self.source / "proxy_assignments.json"
        self.free = "192.0.2.1:1080:user:pass"
        self.hold = "192.0.2.2:1080:user:pass"

    def archive_proxies(self, *clients):
        return proxy_archive.archive_unused_proxies([self.source, *clients], self.autosender, self.archive)

    def test_moves_only_addresses_without_bindings_or_autosender_entries(self):
        auto_proxy = "192.0.2.3:1080:user:pass"
        self.pool.write_bytes(f"# comment\r\n{self.free}\r\n{self.hold}\r\n{auto_proxy}\r\n".encode())
        (self.autosender / "proxies.txt").write_text(auto_proxy, encoding="utf-8")
        other = self.source.parent / "other"
        other.mkdir()
        (other / "proxy_assignments.json").write_text(json.dumps({"account": "192.0.2.2:1080"}), encoding="utf-8")

        self.assertEqual(self.archive_proxies(other), 1)
        self.assertEqual(self.archive.read_text(encoding="utf-8").splitlines(), [self.free])
        self.assertEqual(self.pool.read_bytes(), f"# comment\r\n{self.hold}\r\n{auto_proxy}\r\n".encode())

    def test_waits_until_pending_sessions_can_be_assigned(self):
        self.pool.write_text(self.free + "\n", encoding="utf-8")
        (self.source / "sessions").mkdir()
        (self.source / "sessions" / "new.session").touch()

        self.assertEqual(self.archive_proxies(), 0)
        self.assertFalse(self.archive.exists())

    def test_retry_after_archive_is_saved_and_source_update_fails(self):
        self.pool.write_text(self.free + "\n", encoding="utf-8")
        replace = proxy_archive._replace_text

        def sometimes_fail(path, content):
            if path == self.pool:
                raise PermissionError("source busy")
            replace(path, content)

        with patch.object(proxy_archive, "_replace_text", side_effect=sometimes_fail):
            with self.assertRaises(PermissionError):
                self.archive_proxies()
        self.assertEqual(self.archive_proxies(), 1)
        self.assertEqual(self.archive.read_text(encoding="utf-8").splitlines(), [self.free])

    def test_new_session_cannot_go_direct_after_last_proxy_is_archived(self):
        self.pool.write_text(self.free + "\n", encoding="utf-8")
        pins = ProxyPins(self.pins, load_proxies(self.pool), proxies_path=self.pool)

        self.assertEqual(self.archive_proxies(), 1)
        self.assertIs(pins.assign(["new"])["new"], PROXY_CAPACITY_EXCEEDED)
        self.pool.write_text(self.hold + "\n", encoding="utf-8")
        self.assertEqual(pins.assign(["new"])["new"]["addr"], "192.0.2.2")
