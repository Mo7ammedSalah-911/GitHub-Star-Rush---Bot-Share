import subprocess
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]


def test_startup_defaults_to_preserving_state():
    script = (ROOT / "start_all.sh").read_text(encoding="utf-8")
    assert "CLEAN=0" in script
    assert "--clean" in script
    assert "Type YES to continue with this destructive reset" in script
    assert "archive-kafka-recreated-20261220" in script


def test_clean_cancelled_without_yes_does_not_start_or_remove_services():
    result = subprocess.run(
        ["bash", "start_all.sh", "--clean"],
        cwd=ROOT,
        input="NO\n",
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 2
    assert "Clean cancelled; no project state was changed." in result.stdout
