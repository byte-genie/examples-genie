"""List datasets, or create and optionally verify a semantic model."""

import argparse
import json
from urllib.parse import quote
from client import request, submit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("dataset_id", nargs="?")
    parser.add_argument("--version", type=int)
    parser.add_argument("--name", help="Display name for the saved model")
    parser.add_argument("--rules", help="Business rules to associate with the model")
    parser.add_argument("--verify", action="store_true", help="Check the associated rules")
    args = parser.parse_args()
    if not args.dataset_id:
        print(json.dumps(request("/v1/bi/datasets"), indent=2))
        return
    if not args.name or (args.verify and not args.rules):
        parser.error("Provide --name to build a model and --rules to verify it.")
    payload = {"dataset_id": args.dataset_id, "name": args.name, "rules": args.rules or ""}
    if args.version is not None:
        payload["version"] = args.version
    if input("Type yes to create a saved model: ").strip() != "yes":
        return
    model = submit("/v1/semantic-models", payload)
    print(json.dumps(model, indent=2, ensure_ascii=False))
    if args.verify:
        model_id = quote(model["model_id"], safe="")
        result = submit(f"/v1/semantic-models/{model_id}/verify", {})
        print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
