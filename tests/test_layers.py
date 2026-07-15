from pathlib import Path

from script.check_layers import violations


def test_a_core_module_that_imports_a_client_is_reported(tmp_path: Path) -> None:
    bad = tmp_path / "bad.py"
    bad.write_text("import json\nfrom kubernetes import client\nfrom . import model\n")
    assert violations(bad) == [f"{bad}:2: core imports kubernetes"]
