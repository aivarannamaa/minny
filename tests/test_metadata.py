import shutil
import subprocess
import tarfile
import tomllib
from pathlib import Path

import pytest

import minny


def test_package_metadata_version_matches_runtime_version():
    project_dir = Path(__file__).parent.parent
    with (project_dir / "pyproject.toml").open("rb") as pyproject_file:
        pyproject = tomllib.load(pyproject_file)

    assert pyproject["project"]["version"] == minny.__version__


@pytest.mark.slow
def test_sdist_includes_license_and_tests(tmp_path: Path) -> None:
    uv = shutil.which("uv")
    if uv is None:
        pytest.skip("Building the sdist requires uv")

    subprocess.run(
        [uv, "build", "--sdist", "--out-dir", tmp_path],
        cwd=Path(__file__).parent.parent,
        check=True,
    )
    (sdist,) = tmp_path.glob("*.tar.gz")
    with tarfile.open(sdist) as archive:
        files = {name.partition("/")[2] for name in archive.getnames()}

    assert {
        "LICENSE",
        "tests/test_metadata.py",
        "tests/data/settings/complex.toml",
        "tests/__snapshots__/test_settings_loading.ambr",
    } <= files
