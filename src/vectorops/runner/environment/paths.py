"""Local path validation and regular-file safety shared by project operations."""

from collections.abc import Iterator
from contextlib import contextmanager
import os
from pathlib import Path, PurePosixPath
import stat
from typing import BinaryIO, Literal

from .errors import EnvironmentError, ErrorCode


def resolve_path(
    root: Path,
    value: str,
    *,
    follow_final: bool = True,
    mutation: bool = False,
    allow_external: bool = False,
) -> Path:
    path = PurePosixPath(value)
    if not value or "\0" in value:
        raise EnvironmentError(
            ErrorCode.INVALID_PATH, "path must be nonempty without NULs"
        )
    if not allow_external and (path.is_absolute() or ".." in path.parts):
        raise EnvironmentError(
            ErrorCode.OUTSIDE_ROOT, "path must be relative without '..'"
        )
    candidate = (
        root / Path(value).expanduser()
        if allow_external
        else root.joinpath(*path.parts)
    )
    resolved = (
        candidate.resolve()
        if follow_final or candidate == root
        else candidate.parent.resolve() / candidate.name
    )
    if not allow_external and not resolved.is_relative_to(root):
        raise EnvironmentError(
            ErrorCode.OUTSIDE_ROOT, "path resolves outside target root"
        )
    if mutation and resolved == root:
        raise EnvironmentError(ErrorCode.DENIED, "cannot mutate the target root")
    return resolved


def path_scope(root: Path, value: str) -> Literal["internal", "external"]:
    resolved = resolve_path(root, value, allow_external=True)
    return "internal" if resolved.is_relative_to(root.resolve()) else "external"


def project_readable(value: str) -> bool:
    path = PurePosixPath(value)
    return (
        bool(value)
        and not path.is_absolute()
        and all(
            part != ".." and not part.startswith(".") and not _sensitive_read_name(part)
            for part in path.parts
        )
    )


def _sensitive_read_name(part: str) -> bool:
    name = part.casefold()
    return name.endswith((".pem", ".key", ".p12", ".pfx")) or name in {
        "credentials",
        "secrets",
        "id_rsa",
        "id_ed25519",
    }


@contextmanager
def open_project_read(root: Path, value: str, *, directory: bool) -> Iterator[int]:
    """Open below the target via directory descriptors without following symlinks."""
    if not project_readable(value):
        raise EnvironmentError(
            ErrorCode.DENIED, "path is not eligible for automatic reads"
        )
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    if not root.is_absolute():
        raise EnvironmentError(ErrorCode.DENIED, "target root must be absolute")
    descriptor = os.open(root.anchor, flags | os.O_DIRECTORY)
    parts = (*root.parts[1:], *PurePosixPath(value).parts)
    try:
        for index, part in enumerate(parts):
            child = os.open(
                part,
                flags | (os.O_DIRECTORY if directory or index < len(parts) - 1 else 0),
                dir_fd=descriptor,
            )
            os.close(descriptor)
            descriptor = child
        if not directory:
            info = os.fstat(descriptor)
            if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
                raise EnvironmentError(
                    ErrorCode.UNSUPPORTED,
                    "automatic reads require a regular file with one link",
                )
        yield descriptor
    finally:
        os.close(descriptor)


def check_limit(value: int, maximum: int) -> None:
    if value > maximum:
        raise EnvironmentError(
            ErrorCode.RESOURCE_LIMIT, f"requested limit exceeds {maximum}"
        )


def open_regular(path: Path) -> BinaryIO:
    """Reject special files without blocking on a FIFO during open."""
    descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK)
    try:
        if not stat.S_ISREG(os.fstat(descriptor).st_mode):
            raise EnvironmentError(
                ErrorCode.UNSUPPORTED, "only regular files can be read"
            )
        return os.fdopen(descriptor, "rb")
    except BaseException:
        os.close(descriptor)
        raise
