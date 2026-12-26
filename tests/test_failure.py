from common.failure import failure_reason

QUALITY = """WARNING: Using incubator modules: jdk.incubator.vector
OK     order_id is unique                               7799 rows, 7799 keys
FAILED erp_fr: at most 1.0 % of rejected orders         302 orders, 11.54 %
"""


def test_a_failed_check_gives_its_measure():
    output = QUALITY + "QUALITY CHECK FAILED, nothing is published: erp_fr: at most 1.0 % of rejected orders\n"
    assert failure_reason(output) == "erp_fr: at most 1.0 % of rejected orders (302 orders, 11.54 %)"


def test_a_crash_is_not_hidden_by_a_failed_check():
    """It really happened: the report could not be written, and the task looked like a normal quality failure."""
    output = QUALITY + """Traceback (most recent call last):
  File "/opt/project/quality/__main__.py", line 27, in main
PermissionError: [Errno 13] Permission denied: 'data/lake/reports/quality.json'
"""
    reason = failure_reason(output)
    assert reason.startswith("PermissionError: [Errno 13] Permission denied: 'data/lake/reports/quality.json'")
    assert "302 orders" in reason


def test_a_spark_error_gives_the_java_cause():
    output = """Traceback (most recent call last):
  File "/opt/project/unify/__main__.py", line 22, in main
py4j.protocol.Py4JJavaError: An error occurred while calling o4222.parquet.
: org.apache.spark.SparkException: Unable to clear output directory file:/opt/project/data/lake/unified/customers
\tat org.apache.spark.sql.errors.QueryExecutionErrors$.cannotClearOutputDirectoryError(QueryExecutionErrors.scala:850)
"""
    assert failure_reason(output) == (
        "org.apache.spark.SparkException: Unable to clear output directory file:/opt/project/data/lake/unified/customers")


def test_a_clean_stop_gives_its_message():
    output = "erp_fr: the CDC reader is stopped, the figures would be out of date\n"
    assert failure_reason(output) == "erp_fr: the CDC reader is stopped, the figures would be out of date"


def test_no_output():
    assert "see the log" in failure_reason("")
