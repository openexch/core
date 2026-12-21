import json
import unittest
from unittest.mock import patch

import edge_retention as policy


def sha(n):
    return f"{n:040x}"


def version(n):
    return {"id": n, "name": f"sha256:{n:064x}", "created_at": f"2026-12-{n:02d}T00:00:00Z",
            "metadata": {"container": {"tags": [sha(n)]}}}


def package(digest):
    n = int(digest.split(":")[1], 16)
    return {"repo": "core", "channel": "release" if n in (9, 10) else "edge", "sha": sha(n),
            "tag": "", "version": "", "ref": "refs/heads/main"}


@patch.object(policy, "read_package", side_effect=package)
class Retention(unittest.TestCase):
    def test_active_plus_latest_five_and_all_releases_survive(self, _):
        versions = [version(n) for n in range(10, 0, -1)]
        versions.append(version(11))
        versions[-1]["metadata"]["container"]["tags"].append("stable")
        rows = policy.candidates(versions, {sha(1), sha(9)}, sha(8))
        self.assertEqual([row[1] for row in rows], [3, 2])

    def test_missing_or_invalid_inventory(self, _):
        for val in ("", "none", "main", sha(1) + ",", "abcd"):
            with self.assertRaises(ValueError):
                policy.active_inventory(val)
        with self.assertRaises(ValueError):
            policy.candidates([version(1)], {sha(2)}, sha(1))

    def test_duplicate_pages_abort_before_deletion(self, _):
        with self.assertRaises(ValueError):
            policy.candidates([version(1), version(1)], {sha(1)}, sha(1))

    @patch.object(policy, "run")
    def test_recheck_release_and_version_before_delete(self, run, _):
        pages = [[version(n) for n in range(1, 5)], [version(n) for n in range(5, 8)]]
        refs = sha(2) + "\trefs/tags/v1.0.0-rc.1^{}\n"
        run.side_effect = [json.dumps(pages), json.dumps(version(2)), refs, json.dumps(version(1)), refs, ""]
        policy.prune({sha(6)}, sha(7))
        run.assert_called_with("gh", "api", "--method", "DELETE", policy.API + "/1")
        self.assertEqual(run.call_count, 6)
        run.side_effect = [json.dumps(pages), json.dumps(version(3))]
        with self.assertRaises(ValueError):
            policy.prune({sha(6)}, sha(7))


if __name__ == "__main__":
    unittest.main()
