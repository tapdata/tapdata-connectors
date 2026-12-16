"""Regression coverage for interrupted connector publication."""

import hashlib
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

import publish_connectors as pub


class JarRecoveryTests(unittest.TestCase):
    repo = dict(name="external", url="https://nexus.example/repository/releases/",
                connect_ip="192.0.2.1", username="test", password="test")
    path = "io/tapdata/sample/1/sample-1.jar"
    url = repo["url"] + path

    def test_transfer_budgets(self):
        with patch.object(pub, "transfer_deadline") as timer, patch.object(pub, "_request"):
            for method, suffix, seconds in [("PUT", "", 3600), ("GET", "", 3600),
                                            ("HEAD", "", 600), ("GET", ".sha256", 600)]:
                pub.request(self.repo, self.url + suffix, method=method)
                self.assertEqual(timer.call_args.args[1], seconds)

    def test_pinned_asset_digest_after_upload(self):
        for data, matches in [(b"jar", True), (b"other", False)]:
            asset = {"repository": "releases", "path": "/" + self.path,
                     "checksum": {"sha256": hashlib.sha256(data).hexdigest()}}
            with patch.object(pub, "request", side_effect=[json.dumps({"items": [asset]}), True]) as req:
                self.assertEqual(pub.matches_upload(self.repo, self.url, b"jar"), matches)
                self.assertTrue(req.call_args_list[0].args[1].startswith(
                    "https://nexus.example/service/rest/v1/search/assets?"))
                req.assert_called_with(self.repo, self.url, method="HEAD")

    def test_missing_or_unusable_digest_falls_back_to_bytes(self):
        asset = dict(repository="releases", path=self.path, checksum={"sha256": "a" * 64})
        for result in [None, RuntimeError("forbidden"), b"bad json",
                       json.dumps({"items": [dict(asset, path="other.jar")]}),
                       json.dumps({"items": [dict(asset, checksum={"sha256": "short"})]})]:
            with patch.object(pub, "request", side_effect=[result, b"jar"]) as req:
                self.assertTrue(pub.matches_upload(self.repo, self.url, b"jar"))
                req.assert_called_with(self.repo, self.url)

    @staticmethod
    def response(status, headers, payload):
        response = MagicMock(status=status, headers=headers)
        response.__enter__.return_value = response
        response.read1.side_effect = [payload, b""]
        return response

    def retry(self, second, destination=None):
        first = self.response(200, {"Content-Length": "6", "ETag": '"v1"'}, b"abc")
        with patch.object(pub, "open_request", side_effect=[first, second]) as req, \
                patch.object(pub.time, "sleep"):
            result = pub.request(self.repo, self.url, destination=destination)
            headers = req.call_args.args[1].headers
            self.assertEqual(headers["Range"], "bytes=3-")
            self.assertEqual(headers["If-range"], '"v1"')
            return result

    def test_resume_to_disk_and_memory(self):
        headers = {"Content-Range": "bytes 3-5/6", "ETag": '"v1"', "Content-Length": "3"}
        self.assertEqual(self.retry(self.response(206, headers, b"def")), b"abcdef")
        with tempfile.TemporaryDirectory() as tmp:
            dest = Path(tmp) / "sample.jar"
            self.retry(self.response(206, headers, b"def"), dest)
            self.assertEqual(dest.read_bytes(), b"abcdef")

    def test_ignore_range_restarts_from_zero(self):
        self.assertEqual(self.retry(self.response(200, {"Content-Length": "4"}, b"full")), b"full")

    def test_invalid_range_or_changed_etag_fails_closed(self):
        for value, etag in [("bytes 2-5/6", '"v1"'), ("bytes 3-5/6", '"v2"')]:
            with self.assertRaisesRegex(RuntimeError, "Invalid Nexus partial"):
                self.retry(self.response(206, {"Content-Range": value, "ETag": etag}, b"def"))
