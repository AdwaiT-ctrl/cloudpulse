import argparse
import json

from filelock import FileLock

from .io import ROOT
from .stream import land, seed


def main():
    parser = argparse.ArgumentParser(description="Run CloudPulse on the local Compose network")
    parser.add_argument("action", choices=["seed", "land"])
    action = parser.parse_args().action
    with FileLock(ROOT / "writer.lock", timeout=0):
        print(json.dumps({"seed": seed, "land": land}[action](), indent=2))


if __name__ == "__main__":
    main()
