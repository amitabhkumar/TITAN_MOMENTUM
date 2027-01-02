"""PR-only pytest plugin. Require the original P0 inventory and all added tests."""
from collections import Counter
from hashlib import sha256
from pathlib import Path

import pytest


# Sorted UTF-8 pytest node IDs, joined by one newline with no final newline.
BASELINE = "c195ef517a22af1cb5aceb7c7521c70d6029d333f0d0e61ae4ce3a338ee4d89e"


def _required():
    nodes = []
    for group in Path(__file__).with_name("p0_required.txt").read_text(encoding="utf-8").split("\n\n"):
        prefix, *names = group.splitlines()
        nodes.extend(prefix + "::" + name.strip() for name in names)
    if (len(nodes) != len(set(nodes)) or len(nodes) != 1660
            or sha256("\n".join(sorted(nodes)).encode()).hexdigest() != BASELINE):
        raise pytest.UsageError("Changed P0 baseline inventory")
    extra = Path(__file__).with_name("p0_additions.txt").read_text(encoding="utf-8").splitlines()
    if (len(extra) != 89 or len(set(extra).union(nodes)) != 1749
            or sha256("\n".join(sorted(extra)).encode()).hexdigest() !=
            "06fed9e723a84e5cc78a9306c8f4ec93afafcf46a53d9271279f879f21689d7a"):
        raise pytest.UsageError("Changed P0 delivery and cloud test inventory")
    preflight = Path(__file__).with_name("p0_preflight.txt").read_text(encoding="utf-8").splitlines()
    required = set(nodes).union(extra, preflight)
    if (len(preflight) != 43 or len(required) != 1792
            or sha256("\n".join(sorted(preflight)).encode()).hexdigest() !=
            "dc4b0dfc07cc44a382ee88edae05a39f74ba1c8aa046375bb403d913571c38d8"):
        raise pytest.UsageError("Changed P0 isolation or connector test inventory")
    isolated = Path(__file__).with_name("p0_test_drive.txt").read_text(encoding="utf-8").splitlines()
    if (len(isolated) != 61 or len(required.union(isolated)) != 1853
            or sha256("\n".join(sorted(isolated)).encode()).hexdigest() !=
            "6f2409938272443a41cac2368b355fa8800c48e5a71e5389288a7a119cdea98d"):
        raise pytest.UsageError("Changed P0 test Drive inventory")
    inventory = {
        "tests/test_isolated_inventory.py::test_bhavcopy_calendar_receipt_is_preprovisioned_even_on_denial",
        "tests/test_isolated_inventory.py::test_only_session_staging_paths_change_across_evening_runs",
    }
    required.update(isolated, inventory)
    if len(required) != 1855:
        raise pytest.UsageError("Changed P0 isolated staging inventory")
    return required


class Inventory:
    def __init__(self):
        self.required = _required()
        self.passed = Counter()
        self.incomplete = set()

    def pytest_collectreport(self, report):
        if report.skipped:
            self.incomplete.add(report.nodeid)

    def pytest_deselected(self, items):
        self.incomplete.update(item.nodeid for item in items)

    def pytest_collection_finish(self, session):
        names = [item.nodeid for item in session.items]
        self.selected = set(names)
        missing = self.required - self.selected
        if missing or len(names) != len(self.selected):
            raise pytest.UsageError(
                f"P0 inventory missing {len(missing)} and duplicated {len(names) - len(self.selected)}. "
                f"First missing IDs {sorted(missing)[:5]}"
            )

    def pytest_runtest_logreport(self, report):
        if not report.passed or hasattr(report, "wasxfail"):
            self.incomplete.add(report.nodeid)
        elif report.when == "call":
            self.passed[report.nodeid] += 1

    def pytest_sessionfinish(self, session, exitstatus):
        if exitstatus != 0:
            return
        if self.incomplete or self.passed != Counter(self.selected):
            session.exitstatus = pytest.ExitCode.TESTS_FAILED
            bad = self.incomplete | {node for node in self.selected if self.passed[node] != 1}
            session.config.get_terminal_writer().line(
                f"P0 requires each test to pass exactly once. First incomplete IDs {sorted(bad)[:5]}"
            )


def pytest_configure(config):
    config.pluginmanager.register(Inventory(), "p0-inventory")
