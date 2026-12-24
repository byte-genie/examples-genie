"""Submit a sample policy and review it before registering the rules."""

import json
from client import submit

SOURCE = "Customers earn 2 points per dollar spent. Gold members earn double points."
QUESTION = "How many points does a Gold member earn on a $150 purchase?"


def main():
    print(SOURCE)
    policy = submit("/principio/policies/formalize", {"source": SOURCE})
    print(json.dumps(policy["definition"], indent=2, ensure_ascii=False))
    ref = {"policy_id": policy["policy_id"]}
    if input("Do the rules match? Type yes to save and ask the question: ").strip() != "yes":
        print("Stopped before confirmation.")
        return
    saved = submit("/principio/policies/confirm", ref)
    if saved.get("confirmed") is not True or saved.get("policy_id") != ref["policy_id"]:
        raise SystemExit("Policy confirmation did not match. Stopping.")
    print("Confirmed policy", ref["policy_id"])
    print(QUESTION)
    result = submit("/principio/policies/reason", {**ref, "question": QUESTION})
    answer = result["answer"]
    print(json.dumps(answer, indent=2, ensure_ascii=False))
    if answer["status"] != "answered":
        print("Review the conditions and inputs before using this result.")


if __name__ == "__main__":
    main()
