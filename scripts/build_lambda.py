import shutil
import subprocess
import sys
import tempfile
import zipfile

from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]

OUTPUT = ROOT / "dist" / "cloudphoenix-worker.zip"

MODULES = [
    "__init__.py",
    "validator.py",
    "aws_storage.py",
    "aws_queue.py",
    "aws_state.py",
    "lambda_worker.py"
]


def build_package():

    OUTPUT.parent.mkdir(
        parents=True, exist_ok=True
    )

    with tempfile.TemporaryDirectory() as directory:

        staging = Path(directory)

        subprocess.run(
            [
                sys.executable, "-m", "pip", "install",
                "--target", str(staging),
                "--only-binary=:all:",
                "--platform", "manylinux2014_x86_64",
                "--python-version", "3.15",
                "--no-compile",
                "boto3==1.45.8"
            ],
            check=True
        )

        package = staging / "src"
        package.mkdir()

        for module in MODULES:
            shutil.copy2(
                ROOT / "src" / module,
                package / module
            )

        with zipfile.ZipFile(
            OUTPUT,
            mode="w",
            compression=zipfile.ZIP_DEFLATED
        ) as archive:

            for path in sorted(staging.rglob("*")):

                if path.is_file():

                    name = path.relative_to(
                        staging
                    ).as_posix()

                    archive.write(path, name)

        with zipfile.ZipFile(OUTPUT) as archive:

            assert (
                "src/lambda_worker.py"
                in archive.namelist()
            )

    print("CloudPhoenix: Lambda package created")
    print(f"Package: {OUTPUT}")
    print(f"Size: {OUTPUT.stat().st_size:,} bytes")


if __name__ == "__main__":
    build_package()
    