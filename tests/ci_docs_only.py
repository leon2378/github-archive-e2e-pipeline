"""Return true only when every changed path is public documentation or a preview."""

import os
import subprocess
from pathlib import PurePosixPath


def docs_only(base, head, cwd=None):
    if not base or not head:
        return False
    # A rename out of the source tree must include the deleted source path too.
    result = subprocess.run(
        ["git", "diff", "--no-renames", "--name-only", "-z", base, head, "--"],
        capture_output=True,
        cwd=cwd,
    )
    if result.returncode or not result.stdout:
        return False
    paths = (PurePosixPath(os.fsdecode(p)) for p in result.stdout.rstrip(b"\0").split(b"\0"))
    return all(
        path == PurePosixPath("README.md")
        or (path.parts[0] == "docs" and path.suffix in {".md", ".pdf", ".png", ".mp4", ".gif"})
        for path in paths
    )


if __name__ == "__main__":
    print(str(docs_only(os.getenv("BASE_SHA"), os.getenv("HEAD_SHA"))).lower())
