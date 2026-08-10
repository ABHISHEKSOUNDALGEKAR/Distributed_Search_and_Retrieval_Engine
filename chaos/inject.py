#!/usr/bin/env python3
"""Failure-injection harness for the docker-compose stack.

This drives real Docker container lifecycle events (kill/stop/pause/
network-partition) against the running indexer shards, redis, and
postgres, then polls the query gateway so you can see the fan-out layer
degrade gracefully (partial results from the surviving shards) instead
of failing the whole request -- and recover once the target comes back.

Requires the `docker` CLI to be on PATH and the compose stack already
running (`docker compose up -d`). No third-party Python packages needed
beyond the standard library plus `requests` for polling the gateway.

Examples:
    python3 chaos/inject.py scenario kill-and-recover --target indexer-1
    python3 chaos/inject.py scenario network-partition --target indexer-0 --duration 30
    python3 chaos/inject.py action pause --target indexer-2
    python3 chaos/inject.py monitor --duration 60
"""

import argparse
import json
import subprocess
import sys
import time
from dataclasses import dataclass, field

try:
    import requests
except ImportError:
    print("This script needs the 'requests' package: pip install requests", file=sys.stderr)
    sys.exit(1)

DEFAULT_GATEWAY = "http://localhost:8080"
DEFAULT_NETWORK = "distributed_search_and_retrieval_engine_default"


def run(cmd: list[str]) -> subprocess.CompletedProcess:
    print(f"$ {' '.join(cmd)}")
    return subprocess.run(cmd, capture_output=True, text=True)


def docker_kill(name: str):
    return run(["docker", "kill", name])


def docker_stop(name: str):
    return run(["docker", "stop", name])


def docker_start(name: str):
    return run(["docker", "start", name])


def docker_restart(name: str):
    return run(["docker", "restart", name])


def docker_pause(name: str):
    return run(["docker", "pause", name])


def docker_unpause(name: str):
    return run(["docker", "unpause", name])


def docker_disconnect(name: str, network: str):
    return run(["docker", "network", "disconnect", network, name])


def docker_connect(name: str, network: str):
    return run(["docker", "network", "connect", network, name])


@dataclass
class Probe:
    status_code: int
    shards_queried: int = 0
    shards_ok: int = 0
    took_ms: int = 0
    error: str | None = None


def probe_gateway(gateway: str, query: str = "distributed systems") -> Probe:
    try:
        resp = requests.get(f"{gateway}/search", params={"q": query, "k": 10}, timeout=5)
    except requests.RequestException as e:
        return Probe(status_code=0, error=str(e))
    if resp.status_code != 200:
        return Probe(status_code=resp.status_code, error=resp.text[:200])
    body = resp.json()
    return Probe(
        status_code=200,
        shards_queried=body.get("shards_queried", 0),
        shards_ok=body.get("shards_ok", 0),
        took_ms=body.get("took_ms", 0),
    )


def print_probe(label: str, p: Probe):
    if p.error:
        print(f"  [{label}] ERROR: {p.error}")
    else:
        print(f"  [{label}] status={p.status_code} shards_ok={p.shards_ok}/{p.shards_queried} took_ms={p.took_ms}")


def scenario_kill_and_recover(target: str, gateway: str, settle: float = 3.0):
    """Kill a shard, observe degraded fan-out, restart it, observe recovery."""
    print(f"=== scenario: kill-and-recover target={target} ===")
    print("baseline:")
    print_probe("before", probe_gateway(gateway))

    print(f"\nkilling {target} ...")
    docker_kill(target)
    time.sleep(settle)
    print("during outage:")
    for _ in range(3):
        print_probe("degraded", probe_gateway(gateway))
        time.sleep(1)

    print(f"\nrestarting {target} ...")
    docker_start(target)
    time.sleep(settle * 2)
    print("after recovery:")
    print_probe("recovered", probe_gateway(gateway))
    print("\nExpectation: shards_ok drops by 1 during the outage (partial results,")
    print("not a hard failure) and returns to full shard count after restart.")


def scenario_network_partition(target: str, gateway: str, network: str, duration: float):
    """Disconnect a shard from the docker network to simulate a network
    partition, then heal it after `duration` seconds."""
    print(f"=== scenario: network-partition target={target} duration={duration}s ===")
    print_probe("before", probe_gateway(gateway))

    print(f"\ndisconnecting {target} from network {network} ...")
    docker_disconnect(target, network)
    start = time.time()
    while time.time() - start < duration:
        print_probe("partitioned", probe_gateway(gateway))
        time.sleep(2)

    print(f"\nreconnecting {target} to network {network} ...")
    docker_connect(target, network)
    time.sleep(3)
    print_probe("healed", probe_gateway(gateway))


def scenario_pause_resume(target: str, gateway: str, duration: float):
    """SIGSTOP a container (simulating a hung process) then resume it."""
    print(f"=== scenario: pause-resume target={target} duration={duration}s ===")
    print_probe("before", probe_gateway(gateway))
    docker_pause(target)
    start = time.time()
    while time.time() - start < duration:
        print_probe("paused", probe_gateway(gateway))
        time.sleep(2)
    docker_unpause(target)
    time.sleep(2)
    print_probe("resumed", probe_gateway(gateway))


def monitor(gateway: str, duration: float, interval: float = 2.0):
    print(f"=== monitor gateway={gateway} for {duration}s ===")
    start = time.time()
    while time.time() - start < duration:
        print_probe("monitor", probe_gateway(gateway))
        time.sleep(interval)


ACTIONS = {
    "kill": docker_kill,
    "stop": docker_stop,
    "start": docker_start,
    "restart": docker_restart,
    "pause": docker_pause,
    "unpause": docker_unpause,
}


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--gateway", default=DEFAULT_GATEWAY, help="query gateway base URL")
    sub = parser.add_subparsers(dest="mode", required=True)

    action_p = sub.add_parser("action", help="run a single docker lifecycle action")
    action_p.add_argument("name", choices=sorted(ACTIONS.keys()))
    action_p.add_argument("--target", required=True, help="container name, e.g. indexer-1")

    scenario_p = sub.add_parser("scenario", help="run a scripted failure scenario")
    scenario_p.add_argument("name", choices=["kill-and-recover", "network-partition", "pause-resume"])
    scenario_p.add_argument("--target", required=True)
    scenario_p.add_argument("--network", default=DEFAULT_NETWORK)
    scenario_p.add_argument("--duration", type=float, default=20.0)

    monitor_p = sub.add_parser("monitor", help="just poll the gateway and print shard health")
    monitor_p.add_argument("--duration", type=float, default=60.0)

    args = parser.parse_args()

    if args.mode == "action":
        result = ACTIONS[args.name](args.target)
        print(result.stdout or result.stderr)
    elif args.mode == "scenario":
        if args.name == "kill-and-recover":
            scenario_kill_and_recover(args.target, args.gateway)
        elif args.name == "network-partition":
            scenario_network_partition(args.target, args.gateway, args.network, args.duration)
        elif args.name == "pause-resume":
            scenario_pause_resume(args.target, args.gateway, args.duration)
    elif args.mode == "monitor":
        monitor(args.gateway, args.duration)


if __name__ == "__main__":
    main()
