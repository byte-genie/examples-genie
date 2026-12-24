"""List models or ask a question about your own model."""

import argparse
import json
from client import request, submit


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("model_id", nargs="?")
    parser.add_argument("question", nargs="?")
    parser.add_argument("--plan", action="store_true", help="Generate SQL for review")
    args = parser.parse_args()
    if not (args.model_id or args.question or args.plan):
        result = request("/v1/semantic-models")
    else:
        if not args.model_id or not args.question:
            parser.error("Supply a model ID and a question together.")
        endpoint = "/v1/bi/plan" if args.plan else "/v1/bi/ask"
        result = submit(endpoint, {"model_id": args.model_id, "question": args.question})
        if result["status"] == "needs_clarification":
            print("Use the questions below to refine your request.")
    print(json.dumps(result, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
