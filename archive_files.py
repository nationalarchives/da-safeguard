import csv
import gzip
import os
import re
import shutil
import stat
import tarfile
import time
import uuid
from itertools import chain
from pathlib import Path
from urllib.parse import quote

def raise_walk_error(error):
    raise error


def source_files(source):
    for directory, _, filenames in os.walk(source, onerror=raise_walk_error):
        for filename in filenames:
            path = Path(directory) / filename
            try:
                mode = path.lstat().st_mode
            except FileNotFoundError:
                continue
            if not stat.S_ISREG(mode):
                continue
            if re.search(r"[0-9a-fA-F]{8}\Z", path.name):
                continue
            yield path


def file_version(path):
    info = path.lstat()
    return (
        info.st_dev,
        info.st_ino,
        info.st_size,
        info.st_mtime_ns,
        info.st_ctime_ns,
    )


def archive_pass(source, destination, repository, limit):
    files = iter(source_files(source))
    for first in files:
        archive = destination / f"{uuid.uuid4()}.tar"
        partial = archive.with_suffix(".tar.partial")
        manifest = archive.with_suffix(".csv.gz")
        manifest_partial = manifest.with_suffix(".gz.partial")
        archived = []
        total_size = 0

        with partial.open("xb") as output:
            with tarfile.open(fileobj=output, mode="w") as tar:
                for path in chain((first,), files):
                    version = file_version(path)
                    tar.add(path, arcname=str(path.relative_to(source)), recursive=False)
                    if file_version(path) != version:
                        raise RuntimeError(f"Source changed while archiving: {path}")
                    archived.append((path, version))
                    total_size += version[2]
                    if total_size > limit:
                        break
            output.flush()
            os.fsync(output.fileno())

        with manifest_partial.open("xb") as manifest_output:
            with gzip.open(manifest_output, "wt", encoding="utf-8", newline="") as text:
                writer = csv.writer(text)
                for path, version in archived:
                    encoded_path = "/".join([quote(x) for x in path.relative_to(source / Path("source-tf-safeguard")).as_posix().split("/")])
                    writer.writerow((encoded_path, version[2]))
            manifest_output.flush()
            os.fsync(manifest_output.fileno())

        partial.rename(archive)
        manifest_partial.rename(manifest)
        manifest_copy = source.parent / manifest.name
        if manifest_copy != manifest:
            shutil.copy2(manifest, manifest_copy)
        repository_archive = repository / archive.name
        if repository_archive != archive:
            shutil.move(archive, repository_archive)
        for path, version in archived:
            if file_version(path) != version:
                raise RuntimeError(f"Source changed; refusing to delete: {path}")
            path.unlink()
        print(
            f"Created {repository_archive} and {manifest}: "
            f"{len(archived)} files, {total_size} source bytes"
        )


def archive_files(source, destination, repository, limit):
    while True:
        archive_pass(source, destination, repository, limit)
        time.sleep(60)


def main():
    source = Path(os.environ["SOURCE_DIR"]).resolve()
    destination = Path(os.environ["TAR_DIR"]).resolve()
    repository = Path(os.environ["REPO_DIR"]).resolve()
    limit = int(os.environ["MAX_TAR_BYTES"])
    if limit <= 0:
        raise ValueError("MAX_TAR_BYTES must be a positive integer")
    if not source.is_dir():
        raise ValueError(f"SOURCE_DIR is not a directory: {source}")
    if destination == source or source in destination.parents:
        raise ValueError("TAR_DIR must be outside SOURCE_DIR")
    if repository == source or source in repository.parents:
        raise ValueError("REPO_DIR must be outside SOURCE_DIR")
    destination.mkdir(parents=True, exist_ok=True)
    repository.mkdir(parents=True, exist_ok=True)
    archive_files(source, destination, repository, limit)


if __name__ == "__main__":
    try:
        main()
    except (KeyError, ValueError, OSError, RuntimeError, tarfile.TarError) as error:
        raise SystemExit(f"Archive failed: {error}") from error
