import json
from enum import Enum
from pathlib import Path

from dotenv import load_dotenv
from google import genai
from pydantic import BaseModel

load_dotenv()
client = genai.Client()


class Action(str, Enum):
    fix_code = "fix_code"
    retry_later = "retry_later"
    rerun_silver = "rerun_silver"
    remove_bad_file = "remove_bad_file"
    remove_bad_file_and_rows = "remove_bad_file_and_rows"


class Diagnosis(BaseModel):
    cause: str
    evidence: str
    action: Action
    confidence_percent: int


PROMPT = """You are a data engineer investigating a failed pipeline.
Use only the failure report below. Do not invent facts.
If the report is not enough to be sure, give a lower confidence.
In evidence, name the file, line and error you relied on.

Failure report:
{report}
"""


def diagnose(report):
    response = client.models.generate_content(
        model="gemini-3.6-flash",
        contents=PROMPT.format(report=json.dumps(report, indent=2)),
        config={
            "response_mime_type": "application/json",
            "response_schema": Diagnosis,
        },
    )
    return response.parsed


if __name__ == "__main__":
    for path in sorted(Path("data/failures").glob("*.json")):
        report = json.loads(path.read_text())
        result = diagnose(report)
        print(f"\n=== {path.name}")
        print("Cause:     ", result.cause)
        print("Evidence:  ", result.evidence)
        print("Action:    ", result.action.value)
        print("Confidence:", result.confidence_percent)