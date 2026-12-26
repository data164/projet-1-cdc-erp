"""Find the real reason of a failure in the output of a program.

Used by the alerts of Airflow, which only knows that "the command returned a non-zero exit code".
"""

import re

MAX_LENGTH = 500
# "FAILED erp_fr: at most 1.0 % of rejected orders         302 orders, 11.54 %", written by the quality check
FAILED_CHECK = re.compile(r"^FAILED (?P<check>.+?)\s{2,}(?P<measured>.+)$")
# "PermissionError: [Errno 13] ..." or "org.apache.spark.SparkException: ..."
ERROR = re.compile(r"^(?:: |Caused by: )?(?P<error>(?:\w+\.)*\w*(?:Error|Exception|Exit)\b: .+)$")
NOISE = re.compile(r"^\s+at |^\s*$|^\d\d/\d\d/\d\d .* (?:WARN|INFO) |^WARNING")


def failure_reason(output: str) -> str:
    """A crash first, because it is more serious than a failed check. Otherwise the last lines."""
    lines = [line.rstrip() for line in output.splitlines()]
    reasons = []
    if "Traceback (most recent call last):" in lines:
        errors = [match["error"] for line in lines if (match := ERROR.match(line))]
        # A Java error gives the cause first, then a long list of consequences
        java = [error for error in errors if error.startswith(("org.", "java."))]
        reasons += java[:1] or errors[-1:]
    reasons += [f"{match['check']} ({match['measured']})" for line in lines if (match := FAILED_CHECK.match(line))]
    if not reasons:
        reasons = [line.strip() for line in lines if not NOISE.match(line)][-3:]
    return " | ".join(reasons)[:MAX_LENGTH] or "no message, see the log of the task in Airflow"
