"""The Django test app is a Burmese app: it never imports Celery, kombu or billiard."""

import re
from pathlib import Path

APP = Path(__file__).resolve().parent.parent / "testapps" / "django_app"
IMPORT = re.compile(r"^\s*(import|from)\s+(celery|kombu|billiard)\b", re.MULTILINE)


def test_testapp_has_no_celery_imports():
    found = [
        f"{path.relative_to(APP)}: {m.group(0).strip()}"
        for package in ("proj", "sampleapp")
        for path in sorted((APP / package).rglob("*.py"))
        for m in IMPORT.finditer(path.read_text())
    ]
    assert found == []
