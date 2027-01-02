import sys
from pathlib import Path

from diagnose import Diagnosis, client
from tools import check_host, read_code, recent_changes, show_data

MODEL = "gemini-3.6-flash"

report_path = sorted(Path("data/failures").glob(f"*{sys.argv[1]}*.json"))[-1]
report = report_path.read_text()
print("Investigating", report_path.name)

notes = client.models.generate_content(
    model=MODEL,
    contents=f"""You are a data engineer investigating a failed pipeline.
Use the tools to check the code and the data before you conclude.
Give the cause, the evidence, and the exact old line and new line if code must change.

Failure report:
{report}""",
        config={"tools": [read_code, show_data, recent_changes, check_host]},
).text
print("\nFindings:\n", notes)

result = client.models.generate_content(
    model=MODEL,
    contents=f"Fill in the form using only these findings:\n{notes}",
    config={"response_mime_type": "application/json", "response_schema": Diagnosis},
).parsed
print("\nAction:", result.action.value, "| Confidence:", result.confidence_percent)