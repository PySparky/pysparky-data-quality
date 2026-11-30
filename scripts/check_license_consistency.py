"""Check the source and built distributions for MIT license consistency."""

from __future__ import annotations

import argparse
import tarfile
import zipfile
from email.parser import Parser
from pathlib import Path, PurePosixPath

import tomllib


def fail(message: str) -> None:
    raise SystemExit(f"License consistency check failed: {message}")


def normalize(text: str) -> str:
    return text.replace("\r\n", "\n").strip()


def check_metadata(metadata_text: str, artifact_name: str) -> None:
    metadata = Parser().parsestr(metadata_text)
    expression = metadata.get("License-Expression")
    if expression != "MIT":
        fail(
            f"{artifact_name} declares License-Expression {expression!r}, expected 'MIT'"
        )

    license_files = metadata.get_all("License-File", [])
    if not any(PurePosixPath(name).name.upper() == "LICENSE" for name in license_files):
        fail(f"{artifact_name} does not declare LICENSE in License-File metadata")


def check_source(root: Path) -> str:
    license_path = root / "LICENSE"
    if not license_path.is_file():
        fail("LICENSE is missing")
    license_text = license_path.read_text(encoding="utf-8")
    for required in (
        "MIT License",
        "Permission is hereby granted, free of charge",
        'THE SOFTWARE IS PROVIDED "AS IS"',
    ):
        if required not in license_text:
            fail(f"LICENSE is missing the MIT text marker {required!r}")

    readme = (root / "README.md").read_text(encoding="utf-8")
    if "MIT License" not in readme:
        fail("README.md must identify the MIT License")

    with (root / "pyproject.toml").open("rb") as file:
        project = tomllib.load(file).get("project", {})
    if project.get("license") != "MIT":
        fail(
            f"pyproject.toml declares license {project.get('license')!r}, expected 'MIT'"
        )
    license_files = project.get("license-files", [])
    if "LICENSE" not in license_files:
        fail("pyproject.toml must declare LICENSE in project.license-files")

    provenance = (root / "PROVENANCE.md").read_text(encoding="utf-8")
    if (
        "No source code, tests, examples, or documentation were copied"
        not in provenance
    ):
        fail("PROVENANCE.md must record the clean-room source decision")
    if "CC0-1.0" not in provenance or "not included here" not in provenance:
        fail("PROVENANCE.md must preserve the legacy core's CC0-1.0 provenance")

    notices = (root / "THIRD-PARTY-NOTICES.md").read_text(encoding="utf-8")
    if "no third-party source code" not in notices.lower():
        fail(
            "THIRD-PARTY-NOTICES.md must describe the initial third-party material inventory"
        )
    return normalize(license_text)


def check_wheel(path: Path, license_text: str) -> None:
    with zipfile.ZipFile(path) as wheel:
        names = wheel.namelist()
        metadata_names = [
            name for name in names if name.endswith(".dist-info/METADATA")
        ]
        if len(metadata_names) != 1:
            fail(
                f"{path.name} contains {len(metadata_names)} METADATA files; expected one"
            )
        check_metadata(wheel.read(metadata_names[0]).decode("utf-8"), path.name)

        license_names = [
            name for name in names if PurePosixPath(name).name.upper() == "LICENSE"
        ]
        if not license_names:
            fail(f"{path.name} does not include the MIT LICENSE file")
        if not any(
            normalize(wheel.read(name).decode("utf-8")) == license_text
            for name in license_names
        ):
            fail(f"{path.name} LICENSE content differs from the repository LICENSE")


def check_sdist(path: Path, license_text: str) -> None:
    with tarfile.open(path, mode="r:gz") as source:
        members = source.getmembers()
        metadata_members = [
            member for member in members if member.name.endswith("/PKG-INFO")
        ]
        if len(metadata_members) != 1:
            fail(
                f"{path.name} contains {len(metadata_members)} PKG-INFO files; expected one"
            )
        metadata_file = source.extractfile(metadata_members[0])
        if metadata_file is None:
            fail(f"{path.name} PKG-INFO is not a regular file")
        check_metadata(metadata_file.read().decode("utf-8"), path.name)

        license_members = [
            member
            for member in members
            if PurePosixPath(member.name).name.upper() == "LICENSE" and member.isfile()
        ]
        if not license_members:
            fail(f"{path.name} does not include the MIT LICENSE file")
        license_file = source.extractfile(license_members[0])
        if (
            license_file is None
            or normalize(license_file.read().decode("utf-8")) != license_text
        ):
            fail(f"{path.name} LICENSE content differs from the repository LICENSE")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--dist",
        type=Path,
        required=True,
        help="directory containing uv build artifacts",
    )
    args = parser.parse_args()
    root = Path.cwd()
    license_text = check_source(root)

    wheels = sorted(args.dist.glob("*.whl"))
    sdists = sorted(args.dist.glob("*.tar.gz"))
    if not wheels:
        fail(f"no wheel found in {args.dist}")
    if not sdists:
        fail(f"no source distribution found in {args.dist}")

    for wheel in wheels:
        check_wheel(wheel, license_text)
    for sdist in sdists:
        check_sdist(sdist, license_text)

    print(
        f"License consistency verified: source, {len(wheels)} wheel(s), "
        f"and {len(sdists)} source distribution(s) declare MIT."
    )


if __name__ == "__main__":
    main()
