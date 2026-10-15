"""Test-only outbound HTTP faults for node subprocesses.

Loaded only when tests prepend this directory to a subprocess's PYTHONPATH.
"""

import os
import time
import urllib.error
import urllib.request


_original_urlopen = urllib.request.urlopen


def _faulting_urlopen(request, *args, **kwargs):
    url = request.full_url if isinstance(request, urllib.request.Request) else request
    if os.environ.get("CHORD_TEST_HOLD_FINISH") and url.endswith("/handoff/finish"):
        time.sleep(60)
    rule_file = os.environ.get("CHORD_TEST_BLOCK_PREFIX_FILE")
    if rule_file and os.path.exists(rule_file):
        with open(rule_file, encoding="utf-8") as rule:
            prefix = rule.read().strip()
        if prefix and url.startswith(prefix):
            raise urllib.error.URLError("test-induced outbound partition")
    return _original_urlopen(request, *args, **kwargs)


urllib.request.urlopen = _faulting_urlopen
