import argparse
import json

from filelock import FileLock

from .io import ROOT
from .stream import land, seed


def main():
    parser = argparse.ArgumentParser(description="Run CloudPulse on the local Compose network")
    parser.add_argument("action", choices=["seed", "land", "run", "replay", "benchmark", "dbt"])
    action = parser.parse_args().action
    with FileLock(ROOT / "writer.lock", timeout=0):
        if action in ("seed", "land"):
            result = {"seed": seed, "land": land}[action]()
        elif action == "dbt":
            from .lake import build

            result = {"dbt_tests_passed": build()}
        elif action == "run":
            from .assets import run

            result = run()
        else:
            from .benchmark import benchmark, replay

            result = {"replay": replay, "benchmark": benchmark}[action]()
        print(json.dumps(result, indent=2))


if __name__ == "__main__":
    main()
