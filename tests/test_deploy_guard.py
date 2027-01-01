#!/usr/bin/env python3
"""Deploy-script guard mocks: help/no-arg/unknown/live-unconfirmed must
do zero network and zero deploy. Default target is staging; live needs
the separate explicit --confirm-live DEPLOY-LIVE. Each scenario x30."""
import contextlib
import importlib.util
import io
import pathlib
import sys
import urllib.request

# Local-only test: the guarded deploy script lives outside this
# repository (it carries one installation's deploy targets), so a
# fresh install does not have it. When the script is absent the test
# skips explicitly instead of failing; the guard behaviour itself is
# covered wherever the script exists.
SCRIPT = (pathlib.Path.home() / "workspace" / "custom-connectors"
          / "custom.cloudflare-bridge" / "bin" / "deploy_bale_sleep.py")
if not SCRIPT.exists():
    print("deploy-guard checks: SKIPPED (local deploy script not "
          "present in this installation)")
    raise SystemExit(0)
spec = importlib.util.spec_from_file_location("deploy_bale_sleep", SCRIPT)
mod = importlib.util.module_from_spec(spec)
spec.loader.exec_module(mod)

N = 30
checks = 0


def run(argv):
    """Returns (exit_code_or_None, deployed_targets, network_calls)."""
    deployed, network = [], []
    orig = urllib.request.urlopen
    urllib.request.urlopen = lambda *a, **k: network.append(a)
    try:
        with contextlib.redirect_stdout(io.StringIO()), \
                contextlib.redirect_stderr(io.StringIO()):
            try:
                mod.main(argv, deploy_fn=lambda t: deployed.append(t))
                code = None
            except SystemExit as e:
                code = e.code
    finally:
        urllib.request.urlopen = orig
    return code, deployed, network


def expect(cond, msg):
    global checks
    checks += 1
    assert cond, msg


for _ in range(N):  # --help: exit 0, zero network/deploy
    code, dep, net = run(["--help"])
    expect(code == 0 and dep == [] and net == [], "help guard")
for _ in range(N):  # no-arg: error exit, zero network/deploy
    code, dep, net = run([])
    expect(code == 2 and dep == [] and net == [], "no-arg guard")
for _ in range(N):  # unknown arg: error, zero network/deploy
    code, dep, net = run(["--bogus"])
    expect(code == 2 and dep == [] and net == [], "unknown guard")
for _ in range(N):  # target without --deploy: nothing runs
    code, dep, net = run(["--target", "staging"])
    expect(code == 2 and dep == [] and net == [], "no --deploy guard")
for _ in range(N):  # default target = staging
    code, dep, net = run(["--deploy"])
    expect(code is None and dep == ["staging"] and net == [], "default staging")
for _ in range(N):  # live without separate confirmation: refused
    code, dep, net = run(["--deploy", "--target", "live"])
    expect(code == 2 and dep == [] and net == [], "live unconfirmed")
for _ in range(N):  # live with wrong confirmation phrase: refused
    code, dep, net = run(["--deploy", "--target", "live",
                          "--confirm-live", "yes"])
    expect(code == 2 and dep == [] and net == [], "live wrong phrase")
for _ in range(N):  # live with explicit separate confirmation: allowed
    code, dep, net = run(["--deploy", "--target", "live",
                          "--confirm-live", "DEPLOY-LIVE"])
    expect(code is None and dep == ["live"] and net == [], "live confirmed")

print(f"deploy-guard checks: {checks} pass, 0 fail "
      f"(8 scenarios x{N}, network calls 0 in all)")
