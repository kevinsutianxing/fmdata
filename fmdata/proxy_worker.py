"""Isolate proxy environment mutations from the API and sibling requests."""
import json
import sys
from contextlib import redirect_stdout

from fmdata.recipe_fetcher import RecipeFetcher


def main():
    job = json.load(sys.stdin)
    with redirect_stdout(sys.stderr):
        worker = RecipeFetcher()
        worker.params_override = job["params"]
        result = worker.fetch(job["recipe"], _isolated=True)
    json.dump(result, sys.stdout, default=str)


if __name__ == "__main__":
    main()
