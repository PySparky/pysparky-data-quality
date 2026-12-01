import subprocess
import sys


def test_package_import_does_not_import_pyspark() -> None:
    code = (
        "import sys; from pysparky_data_quality import DataValidator, "
        "ValidationReport, ValidationRule, expectations, report, rules; "
        "assert 'pyspark' not in sys.modules"
    )
    result = subprocess.run(
        [sys.executable, "-c", code],
        check=False,
        capture_output=True,
        text=True,
    )

    assert result.returncode == 0, result.stderr
