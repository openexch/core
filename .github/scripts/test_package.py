#!/usr/bin/env python3
"""Tests of package.py's manifest (contract 2): run with python3 -I .github/scripts/test_package.py."""

import contextlib
import hashlib
import importlib.util
import io
import json
import os
import sys
import tempfile
import unittest
import zipfile

sys.dont_write_bytecode = True

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(os.path.dirname(HERE))
spec = importlib.util.spec_from_file_location("package", os.path.join(HERE, "package.py"))
package = importlib.util.module_from_spec(spec)
spec.loader.exec_module(package)

SHA = "0123456789abcdef0123456789abcdef01234567"
SCHEMA = (b'<?xml version="1.0" encoding="UTF-8"?>\n'
          b'<sbe:messageSchema xmlns:sbe="http://fixprotocol.io/2016/sbe" id="2" version="15"/>\n')
CLUSTER = {"provides": {"money-wire": 15, "order-journal": 2, "core-behaviour": 5, "aeron-protocol": 1},
           "settings": ["CORE_ROLE", "CORE_AUTH_KEYS"]}
PROJECTOR = {"provides": {"money-read-db": 2}, "settings": []}
BRIDGE = {"provides": {"bridge-cli": 2}, "settings": []}

MODULE = "io/aeron/cluster/"
OFFICIAL = {MODULE + "ConsensusModuleAgent.class": b"official agent", MODULE + "Election.class": b"official election"}
COPY = {MODULE + "ConsensusModuleAgent.class": b"copy agent", MODULE + "Election.class": b"copy election"}
MEMBER_AERON = "# test\n" + "".join(f"{n} {hashlib.sha256(content).hexdigest()} {name}\n"
                                    for n, aeron in ((1, OFFICIAL), (2, COPY)) for name, content in aeron.items())


def with_consensus(number):
    provides = dict(CLUSTER["provides"], **({} if number is None else {"cluster-consensus": number}))
    return {package.CLUSTER_JAR: dict(CLUSTER, provides=provides), package.PROJECTOR_JAR: PROJECTOR,
            package.BRIDGE_JAR: BRIDGE}


class Package:
    """A staged package directory: four jars (zip files) with their entries, and an interfaces.json."""

    def __init__(self, tmp, requires=None, schema=SCHEMA, markers=True, aeron=OFFICIAL):
        self.dir = os.path.join(tmp, "pkg")
        files = os.path.join(self.dir, "files")
        os.makedirs(files)
        os.makedirs(os.path.join(self.dir, "entries"))
        entries = []
        for jar in ("core-cluster", "core-projector", "core-bridge", "core-loadgen"):
            name = f"{jar}.jar-linux-all"
            path = os.path.join(files, name)
            with zipfile.ZipFile(path, "w") as z:
                z.writestr("META-INF/MANIFEST.MF", "Manifest-Version: 1.0\n")
                if jar == "core-cluster":
                    for entry, content in aeron.items():
                        z.writestr(entry, content)
                    z.writestr("sbe/money-schema.xml", schema)
                    if markers:
                        z.writestr("reserved-position-limit-v1", "1\n")
                if jar in ("core-cluster", "core-projector") and markers:
                    z.writestr("market-catalog-v1", "1\n")
            entries.append({"name": name, "sha256": package.sha256_of(path), "bytes": os.path.getsize(path),
                            "goos": "linux", "goarch": "all"})
        with open(os.path.join(self.dir, "entries", "all.json"), "w") as f:
            json.dump(entries, f)
        self.interfaces = os.path.join(tmp, "interfaces.json")
        with open(self.interfaces, "w") as f:
            f.write(requires if isinstance(requires, str) else
                    json.dumps({"requires": requires if requires is not None else {"core-behaviour": [5, 5]}}))


def fake_describe(outputs):
    by_main = {main: outputs[jar] for jar, main in package.DESCRIBED}

    def run(jar, main):
        out = by_main[main]
        return out if isinstance(out, str) else json.dumps(out) + "\n"
    return run


def manifest(pkg, outputs=None, short_sha=SHA[:7]):
    outputs = outputs or {package.CLUSTER_JAR: CLUSTER, package.PROJECTOR_JAR: PROJECTOR, package.BRIDGE_JAR: BRIDGE}
    saved, saved_argv = package.run_describe, sys.argv
    package.run_describe = fake_describe(outputs)
    sys.argv = ["package.py", "manifest", "--pkg", pkg.dir, "--arch", "all", "--repo", "core", "--sha", SHA,
                "--short-sha", short_sha, "--ref", "refs/heads/main", "--channel", "edge",
                "--built-at", "2026-12-21T10:00:00Z", "--run-id", "42", "--interfaces", pkg.interfaces]
    try:
        with contextlib.redirect_stdout(io.StringIO()):
            package.main()
    finally:
        package.run_describe, sys.argv = saved, saved_argv
    with open(os.path.join(pkg.dir, "files", "manifest.json")) as f:
        return json.load(f)


class ManifestContract2Test(unittest.TestCase):

    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.addCleanup(setattr, package, "MEMBER_AERON", package.MEMBER_AERON)
        package.MEMBER_AERON = os.path.join(self.tmp.name, "member-aeron.sha256")
        with open(package.MEMBER_AERON, "w") as f:
            f.write(MEMBER_AERON)

    def refused(self, pkg, outputs=None, short_sha=SHA[:7]):
        err = io.StringIO()
        with contextlib.redirect_stderr(err), self.assertRaises(SystemExit):
            manifest(pkg, outputs, short_sha)
        self.assertFalse(os.path.exists(os.path.join(pkg.dir, "files", "manifest.json")))
        return err.getvalue()

    def test_writes_contract_2_from_the_jars_and_interfaces_json(self):
        m = manifest(Package(self.tmp.name, {"core-behaviour": [5, 5], "aeron-protocol": [1, 1]}))
        self.assertEqual(["contract", "repo", "sha", "shortSha", "ref", "tag", "channel", "version", "builtAt",
                          "runId", "provides", "requires", "moneySchemaSha256", "settings", "artifacts"], list(m))
        self.assertEqual(2, m["contract"])
        self.assertEqual({"aeron-protocol": 1, "bridge-cli": 2, "core-behaviour": 5, "market-catalog": 1,
                          "money-read-db": 2, "money-wire": 15, "order-journal": 2, "reserved-position-limit": 1},
                         m["provides"])
        self.assertEqual({"aeron-protocol": [1, 1], "core-behaviour": [5, 5]}, m["requires"])
        self.assertEqual(hashlib.sha256(SCHEMA).hexdigest(), m["moneySchemaSha256"])
        self.assertEqual(["CORE_AUTH_KEYS", "CORE_ROLE"], m["settings"])
        self.assertEqual(4, len(m["artifacts"]))

    def test_the_repository_interfaces_json_is_accepted(self):
        with open(os.path.join(ROOT, "interfaces.json")) as f:
            text = f.read()
        cluster = dict(CLUSTER, provides=dict(CLUSTER["provides"], **{"egress-total-bound": 1, "market-worst-price-sent": 1}))
        m = manifest(Package(self.tmp.name, text), {package.CLUSTER_JAR: cluster, package.PROJECTOR_JAR: PROJECTOR,
                                                    package.BRIDGE_JAR: BRIDGE})
        self.assertEqual(json.loads(text)["requires"], m["requires"])
        self.assertEqual(1, m["provides"]["market-worst-price-sent"])
        self.assertEqual(1, m["provides"]["egress-total-bound"])

    def test_refuses_a_short_sha_that_is_not_the_first_seven_characters(self):
        pkg = Package(self.tmp.name)
        other = ("0" if SHA[0] != "0" else "1") + SHA[1:7]
        for short in ("", SHA[:6], SHA[:8], SHA, other):
            with self.subTest(short=short):
                self.assertIn("is not the first 7 characters", self.refused(pkg, short_sha=short))

    def test_markers_absent_provide_nothing(self):
        m = manifest(Package(self.tmp.name, markers=False))
        self.assertNotIn("market-catalog", m["provides"])
        self.assertNotIn("reserved-position-limit", m["provides"])

    def test_refuses_an_unknown_interface_in_requires(self):
        self.assertIn("unknown interface 'order-wires'",
                      self.refused(Package(self.tmp.name, {"order-wires": [13, 13]})))

    def test_refuses_min_above_max(self):
        self.assertIn("min 5 > max 4", self.refused(Package(self.tmp.name, {"core-behaviour": [5, 4]})))

    def test_refuses_a_malformed_range(self):
        for bad in ([4], [4, 5, 6], [0, 5], [True, 5], [4, "5"], {"min": 4}):
            with self.subTest(bad=bad):
                tmp = tempfile.mkdtemp(dir=self.tmp.name)
                self.assertIn("core-behaviour", self.refused(Package(tmp, {"core-behaviour": bad})))

    def test_refuses_interfaces_json_with_another_key_or_a_duplicate(self):
        tmp = tempfile.mkdtemp(dir=self.tmp.name)
        self.assertIn("must be exactly", self.refused(Package(tmp, '{"requires": {}, "provides": {}}')))
        tmp = tempfile.mkdtemp(dir=self.tmp.name)
        self.assertIn("twice", self.refused(
            Package(tmp, '{"requires": {"core-behaviour": [5, 5], "core-behaviour": [4, 4]}}')))

    def test_refuses_an_unknown_interface_a_jar_provides(self):
        cluster = dict(CLUSTER, provides=dict(CLUSTER["provides"], **{"money-wires": 15}))
        self.assertIn("unknown interface 'money-wires'", self.refused(
            Package(self.tmp.name),
            {package.CLUSTER_JAR: cluster, package.PROJECTOR_JAR: PROJECTOR, package.BRIDGE_JAR: BRIDGE}))

    def test_refuses_two_jars_disagreeing(self):
        projector = {"provides": {"money-read-db": 2, "money-wire": 14}, "settings": []}
        self.assertIn("money-wire is provided as 15 and as 14", self.refused(
            Package(self.tmp.name),
            {package.CLUSTER_JAR: CLUSTER, package.PROJECTOR_JAR: projector, package.BRIDGE_JAR: BRIDGE}))

    def test_refuses_a_money_schema_of_another_version_than_the_codecs(self):
        self.assertIn("the codecs speak money-wire 15",
                      self.refused(Package(self.tmp.name, schema=SCHEMA.replace(b'version="15"', b'version="16"'))))

    def test_refuses_a_description_that_is_not_one_strict_line(self):
        for bad in ('{"provides": {}}\n', '{"provides": {}, "settings": [], "features": []}\n',
                    '{"provides": {}, "settings": []}\n{"provides": {}, "settings": []}\n',
                    '{"provides": {"bridge-cli": 0}, "settings": []}\n',
                    '{"provides": {}, "settings": ["core.role"]}\n'):
            with self.subTest(bad=bad):
                tmp = tempfile.mkdtemp(dir=self.tmp.name)
                self.refused(Package(tmp), {package.CLUSTER_JAR: CLUSTER, package.PROJECTOR_JAR: PROJECTOR,
                                            package.BRIDGE_JAR: bad})

    def test_the_number_and_the_aeron_of_the_member_agree(self):
        both = dict(OFFICIAL, **{MODULE + "Election.class": b"copy election"})
        for name, aeron, number, needle in (
                ("the copy without the number", COPY, None, "does not carry the Aeron of cluster-consensus 1"),
                ("the copy with 1", COPY, 1, "does not carry the Aeron of cluster-consensus 1"),
                ("official Aeron with 2", OFFICIAL, 2, "does not carry the Aeron of cluster-consensus 2"),
                ("a mixture with 2", both, 2, "does not carry the Aeron of cluster-consensus 2"),
                ("a mixture without the number", both, None, "does not carry the Aeron of cluster-consensus 1"),
                ("no Aeron", {}, 2, "does not carry the Aeron of cluster-consensus 2"),
                ("a number with no classes", COPY, 3, "names no classes for cluster-consensus 3")):
            with self.subTest(name):
                tmp = tempfile.mkdtemp(dir=self.tmp.name)
                self.assertIn(needle, self.refused(Package(tmp, aeron=aeron), with_consensus(number)))
        for aeron, number in ((COPY, 2), (OFFICIAL, None), (OFFICIAL, 1)):
            with self.subTest(number=number):
                m = manifest(Package(tempfile.mkdtemp(dir=self.tmp.name), aeron=aeron), with_consensus(number))
                self.assertEqual(number, m["provides"].get("cluster-consensus"))

    def test_the_repository_names_five_classes_for_each_number(self):
        with open(os.path.join(HERE, "member-aeron.sha256")) as f:
            lines = [line.split() for line in f if not line.startswith("#")]
        self.assertEqual({"1", "2"}, {n for n, _, _ in lines})
        one, two = ({c: h for n, h, c in lines if n == k} for k in "12")
        self.assertEqual(5, len(one))
        self.assertEqual(set(one), set(two))
        self.assertFalse(set(one.values()) & set(two.values()))

    def test_the_repository_interfaces_json_is_valid(self):
        requires = package.load_requires(os.path.join(ROOT, "interfaces.json"))
        self.assertTrue(requires)


if __name__ == "__main__":
    unittest.main()
