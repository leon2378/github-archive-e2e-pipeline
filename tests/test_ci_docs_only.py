import subprocess

import pytest
from ci_docs_only import docs_only


def commit(root, *files):
    def git(*args):
        return subprocess.check_output(["git", *args], cwd=root, text=True).strip()

    for filename in files:
        path = root / filename
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(filename)
    git("add", "-A")
    git("-c", "user.name=CI", "-c", "user.email=test@example.org", "commit", "-qm", "fixture")
    return git("rev-parse", "HEAD")


@pytest.fixture
def history(tmp_path):
    subprocess.run(["git", "init", "-q"], cwd=tmp_path, check=True)
    return tmp_path, commit(tmp_path, "src/job.py")


@pytest.mark.parametrize(
    ("files", "expected"),
    [
        (("README.md", "docs/guide.md", "docs/images/overview.png", "docs/preview.pdf"), True),
        (("docs/demo.mp4", "docs/images/preview.gif"), True),
        (("demo.mp4",), False),
        (("docs/README.md", "resources/dashboard.yml"), False),
        (("docs/report.py",), False),
        (("src/models/README.md",), False),
        (("README.md", ".github/workflows/ci.yml"), False),
        (("docs/images/figure 1.png", "docs/guide.md.sql"), False),
    ],
)
def test_only_presentation_changes_skip_deployment(history, files, expected):
    root, base = history
    assert docs_only(base, commit(root, *files), root) is expected


def test_moved_source_still_deploys(history):
    root, base = history
    (root / "src/job.py").rename(root / "README.md")
    assert not docs_only(base, commit(root), root)


def test_missing_base_or_empty_diff_still_deploys(history):
    root, head = history
    for base in (None, "", "0" * 40, head):
        assert not docs_only(base, head, root)
