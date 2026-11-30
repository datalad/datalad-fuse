"""Backend-agnostic adapter layer for remote file access."""

from __future__ import annotations

import atexit
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import datetime, timezone
from enum import Enum
from functools import cache
from itertools import chain
import json
import logging
import os
import os.path
from pathlib import Path
import subprocess
from types import TracebackType
from typing import IO, Any, Callable, Optional, Tuple, cast
from urllib.parse import urlparse
import urllib.request

import boto3
from botocore import UNSIGNED
from botocore.config import Config as BotocoreConfig
from datalad import cfg
from datalad.distribution.dataset import Dataset
from datalad.support.annexrepo import AnnexRepo
from datalad.support.gitrepo import GitRepo
from datalad.utils import get_dataset_root
import methodtools

from .backends import DEFAULT_BACKENDS, Backend
from .consts import CACHE_SIZE
from .fsspec import FsspecBackend
from .remfile import RemfileBackend
from .utils import AnnexKey, is_annex_dir_or_key

lgr = logging.getLogger("datalad.fuse.adapter")


class FileState(Enum):
    """State of a file in a dataset, as returned by ``get_file_state()``"""

    #: The file is not annexed (e.g. committed to git directly); it is read
    #: from disk.
    NOT_ANNEXED = 1
    #: The file is annexed but its content is not present locally; it is read
    #: from a remote URL.
    NO_CONTENT = 2
    #: The file is annexed and its content is present locally; it is read from
    #: disk.
    HAS_CONTENT = 3


@dataclass(frozen=True)
class RemoteContent:
    """The content of an annexed file that is not present locally, as returned
    by ``get_remote_content()``"""

    #: The git-annex key of the content
    key: AnnexKey
    #: The http(s) URLs found for the content, in the order in which they are
    #: tried by ``open()`` (see :meth:`DatasetAdapter.get_urls`)
    urls: list[str]


# ---------------------------------------------------------------------------
# Backend creation helpers
# ---------------------------------------------------------------------------


def resolve_backends(
    backends: Optional[str] = None, config: Optional[Any] = None
) -> tuple[str, bool]:
    """Resolve backends spec from *backends* argument, config, or default.

    *config* is a dataset's :class:`~datalad.config.ConfigManager`, so that a
    per-dataset ``datalad.fusefs.backends`` in ``.git/config`` or
    ``.datalad/config`` is honored; it inherits the global overrides (``-c``),
    so it is a superset of the global ``datalad.cfg``.  Falls back to the
    global config when not given.

    Returns ``(spec, explicit)`` where ``explicit`` is True when the user (or
    config) supplied the spec and False when falling back to
    :data:`~datalad_fuse.backends.DEFAULT_BACKENDS`.  Callers use
    ``explicit`` to decide whether a missing backend is a warning (explicit)
    or a silent skip (default).
    """
    if backends is not None:
        return backends, True
    from_cfg = (config if config is not None else cfg).get(
        "datalad.fusefs.backends", None
    )
    if from_cfg is not None:
        return str(from_cfg), True
    return DEFAULT_BACKENDS, False


def create_backends(
    spec: str, path: str | Path, caching: bool, explicit: bool = True
) -> list[Backend]:
    """Instantiate backends from a comma-separated *spec*.

    Backends that cannot be imported are skipped; missing backends requested
    via an *explicit* spec (user argument or config) are logged as warnings,
    while those missing from the default spec are logged at debug level only.
    Raises ``ValueError`` if no usable backend remains.
    """
    backends: list[Backend] = []
    for name in spec.split(","):
        name = name.strip()
        if not name:
            # tolerate stray commas / whitespace, e.g. "remfile,,fsspec"
            continue
        try:
            if name == "fsspec":
                backends.append(FsspecBackend(path, caching))
            elif name == "remfile":
                backends.append(RemfileBackend(path, caching))
            else:
                raise ValueError(f"Unknown backend: {name!r}")
        except ImportError as e:
            if explicit:
                lgr.warning(
                    "Backend %r requested but not available (%s); skipping. "
                    "Install its package or adjust the --backends spec.",
                    name,
                    e,
                )
            else:
                lgr.debug("Backend %r not available (not installed), skipping", name)
    if not backends:
        raise ValueError(
            f"No usable backends from spec {spec!r}. "
            "Install missing packages or adjust --backends / "
            "datalad.fusefs.backends config."
        )
    return backends


def replayable(it: Iterator[str]) -> Callable[[], Iterator[str]]:
    """Wrap *it* so it can be iterated repeatedly, consuming it only once.

    Each returned iterator replays what has already been pulled from *it*
    before pulling anything new, so the underlying generator stays lazy.
    """
    seen: list[str] = []

    def replay() -> Iterator[str]:
        yield from seen
        for item in it:
            seen.append(item)
            yield item

    return replay


def is_http_url(s: str) -> bool:
    return s.lower().startswith(("http://", "https://"))


def is_annex_initialized(path: str | Path) -> bool:
    """Whether git-annex is initialized in the git repository at ``path``

    That is, whether ``annex.uuid`` is set in its configuration, which
    ``git annex init`` sets.  No ``git annex`` command is run.
    """
    r = subprocess.run(
        ["git", "-C", str(path), "config", "--get", "annex.uuid"],
        capture_output=True,
        text=True,
    )
    return r.returncode == 0 and bool(r.stdout.strip())


_aneksajo_cache: dict[str, bool] = {}


def _is_aneksajo(base_url: str) -> bool:
    """Check if a URL points to a Forgejo-aneksajo instance.

    Probes ``{scheme}://{host}/api/forgejo/v1/version`` and checks whether
    the version string contains ``git-annex``, which indicates the
    forgejo-aneksajo fork.

    Results are cached per ``scheme://host:port`` for the process lifetime.
    """
    parsed = urlparse(base_url)
    # Cache key without userinfo so credentials don't fragment the cache
    host = parsed.hostname or ""
    port_suffix = f":{parsed.port}" if parsed.port else ""  # noqa: E231
    cache_key = f"{parsed.scheme}://{host}{port_suffix}"  # noqa: E231

    if cache_key in _aneksajo_cache:
        return _aneksajo_cache[cache_key]

    try:
        api_url = f"{cache_key}/api/forgejo/v1/version"
        req = urllib.request.Request(api_url, method="GET")
        req.add_header("Accept", "application/json")
        with urllib.request.urlopen(req, timeout=10) as resp:
            data = json.loads(resp.read().decode())
            result = "git-annex" in data.get("version", "")
    except Exception:
        lgr.debug("_is_aneksajo(%s) probe failed", cache_key, exc_info=True)
        result = False

    _aneksajo_cache[cache_key] = result
    lgr.debug("_is_aneksajo(%s) = %s", cache_key, result)
    return result


# ---------------------------------------------------------------------------
# Dataset / Adapter layer
# ---------------------------------------------------------------------------


class DatasetAdapter:
    """Read access to the files of a single dataset.

    Files that are not annexed, and annexed files whose content is present
    locally, are opened from disk.  Annexed files without local content are
    opened from one of the http(s) URLs found for their git-annex key (see
    :meth:`get_urls`), reading only the needed parts of the file.

    Parameters
    ----------
    path : str or Path
        Top directory of the dataset (any git or git-annex repository).
    caching : bool
        If true, keep the data fetched from remote URLs in a sparse on-disk
        cache under ``<path>/.git/datalad/cache/`` (one subdirectory per
        backend), to be reused by subsequent reads (with the ``fsspec``
        backend, for a week after they were first cached).  If false, data are
        only buffered in memory while a file is open.
    mode_transparent : bool
        If true, paths of key files under ``.git/annex/objects/`` (the targets
        of annexed symlinks) are opened as annexed content, fetched from a
        remote URL if not present locally.
    init_annex : bool
        If false and git-annex is not initialized in the dataset (e.g., in a
        fresh ``git clone``), do not run any ``git annex`` command, which would
        initialize it (modifying the repository): annexed files without local
        content then cannot be opened (see :attr:`annex_initialized`).
    backends : str, optional
        Comma-separated, priority-ordered backends to try, e.g.
        ``"remfile,fsspec"``.  Defaults to the ``datalad.fusefs.backends``
        configuration option, or to
        :data:`~datalad_fuse.backends.DEFAULT_BACKENDS`.

    Notes
    -----
    Call :meth:`close` (or use :func:`contextlib.closing`) when done, to stop
    the ``git annex`` processes started for the dataset.
    """

    #: Whether ``git annex`` commands are not run, git-annex not being
    #: initialized in the dataset and ``init_annex`` false
    annex_disabled = False

    def __init__(
        self,
        path: str | Path,
        caching: bool,
        mode_transparent: bool = False,
        init_annex: bool = True,
        backends: Optional[str] = None,
    ) -> None:
        self.path = Path(path)
        self.mode_transparent = mode_transparent
        self.annex: Optional[AnnexRepo] = None
        #: Whether git-annex is initialized in the dataset (it is not after a
        #: plain ``git clone``)
        self.annex_initialized = is_annex_initialized(self.path)
        repo: GitRepo
        if self.annex_initialized or init_annex:
            repo = Dataset(path).repo
            if isinstance(repo, AnnexRepo):
                self.annex = repo
        else:
            lgr.debug(
                "%s: git-annex not initialized and we were instructed not"
                " to initialize; will error out if reading annexed content",
                path,
            )
            # Not loaded by DataLad as a git-annex repository: checking whether
            # a repository without git-annex initialized has a git-annex
            # branch, it leaves the pipes of the `git` process unclosed.
            repo = GitRepo(path)
            self.annex_disabled = True
        self.commit_dt = datetime.fromtimestamp(repo.get_commit_date(), tz=timezone.utc)
        spec, explicit = resolve_backends(backends, config=repo.config)
        self._backends = create_backends(spec, path, caching, explicit=explicit)

    def close(self) -> None:
        """Stop the batched ``git annex`` processes started for the dataset"""
        if self.annex is not None:
            self.annex._batched.clear()

    @methodtools.lru_cache(maxsize=CACHE_SIZE)
    def get_file_state(self, relpath: str) -> tuple[FileState, Optional[AnnexKey]]:
        """Determine whether a file is annexed and has its content present

        Results are cached (for the most recently queried files).

        Parameters
        ----------
        relpath : str
            Path of the file relative to the top directory of the dataset.

        Returns
        -------
        tuple of (FileState, AnnexKey or None)
            The state of the file, and its git-annex key if it is annexed.
        """
        p = self.path / relpath
        lgr.debug("get_file_state: %s", relpath)

        def handle_path_under_annex_objects(
            p: Path,
        ) -> tuple[FileState, Optional[AnnexKey]]:
            iadok = is_annex_dir_or_key(p)
            if isinstance(iadok, AnnexKey):
                if p.exists():
                    return (FileState.HAS_CONTENT, iadok)
                else:
                    return (FileState.NO_CONTENT, iadok)
            else:
                return (FileState.NOT_ANNEXED, None)

        # Shortcut handling of content under .git, in particular - annex key paths
        if self.mode_transparent and relpath.startswith(".git/"):
            return handle_path_under_annex_objects(p)

        # A regular file or git link for which we need to explicitly ask annex about
        if not p.is_symlink():
            if p.stat().st_size < 1024 and self.annex is not None:
                if self.annex.is_under_annex(relpath, batch=True):
                    key = AnnexKey.parse(self.annex.get_file_key(relpath, batch=True))
                    if self.annex.file_has_content(relpath, batch=True):
                        return (FileState.HAS_CONTENT, key)
                    else:
                        return (FileState.NO_CONTENT, key)
            return (FileState.NOT_ANNEXED, None)

        return handle_path_under_annex_objects(
            Path(os.path.normpath(p.parent / os.readlink(p)))
        )

    def get_urls(self, key: str) -> Iterator[str]:
        """Yield candidate http(s) URLs for the content of an annex key

        URLs are yielded in the order in which they are tried by :meth:`open`:

        1. http(s) URLs recorded in git-annex for the key, as reported by
           ``git annex whereis`` (e.g. those of the ``web`` special remote);
        2. ``annex/objects/...`` locations on the http(s) git remotes that
           ``git annex whereis`` lists as having the key, including the
           ``annex/objects`` endpoint of Forgejo-aneksajo instances.

        URLs on S3 special remotes with ``exporttree=yes`` are not included;
        :meth:`open` falls back to them via :meth:`get_exporttree_urls`.

        Parameters
        ----------
        key : str
            A git-annex key, e.g. ``str(AnnexKey)``.
        """
        assert self.annex is not None
        # TODO: switch to batch=True whenever
        # https://github.com/datalad/datalad/pull/6379 is merged/released.
        # Will need a recent git-annex to work!
        whereis = self.annex.whereis(key, output="full", batch=False, key=True)
        remote_uuids = []
        for ru, v in whereis.items():
            remote_uuids.append(ru)
            for u in v["urls"]:
                if is_http_url(u):
                    yield u

        path_mixed = self.annex._batched.get(
            "examinekey",
            annex_options=["--format=annex/objects/${hashdirmixed}${key}/${key}\\n"],
            path=self.annex.path,
        )(key)
        path_lower = self.annex._batched.get(
            "examinekey",
            annex_options=["--format=annex/objects/${hashdirlower}${key}/${key}\\n"],
            path=self.annex.path,
        )(key)

        uuid2remote_url = {}
        aneksajo_uuids: set[str] = set()
        for r in self.annex.get_remotes():
            if (ru := self.annex.config.get(f"remote.{r}.annex-uuid")) is None:
                continue
            if (remote_url := self.annex.config.get(f"remote.{r}.url")) is None:
                continue
            remote_url = self.annex.config.rewrite_url(remote_url)
            uuid2remote_url[ru] = remote_url
            # Detect Forgejo-aneksajo instances via API probe (cached).
            # TODO: pushurl could be different from url, should also check
            #   remote.{r}.pushurl config
            # TODO: SSH remote URLs not yet supported -- would need to
            #   derive the HTTP base URL from the SSH URL
            if is_http_url(remote_url) and _is_aneksajo(remote_url):
                aneksajo_uuids.add(ru)

        for ru in remote_uuids:
            try:
                base_url = uuid2remote_url[ru]
            except KeyError:
                continue
            if is_http_url(base_url):
                base_stripped = base_url.rstrip("/")
                # Forgejo/Gitea with aneksajo: use annex/objects endpoint
                # which supports HEAD and Range requests.
                # See https://codeberg.org/forgejo-aneksajo/forgejo-aneksajo/issues/111
                if ru in aneksajo_uuids and base_stripped.endswith(".git"):
                    forge_base = base_stripped[:-4].rstrip("/")
                    yield forge_base + "/" + path_lower
                if base_stripped.lower().endswith("/.git"):
                    paths = [path_mixed, path_lower]
                else:
                    paths = [
                        path_lower,
                        path_mixed,
                        f".git/{path_lower}",
                        f".git/{path_mixed}",
                    ]
                for p in paths:
                    yield base_stripped + "/" + p

    def get_remote_content(self, relpath: str) -> Optional[RemoteContent]:
        """Return the key and the URLs of the content of an annexed file that
        is not present locally

        Parameters
        ----------
        relpath : str
            Path of the file relative to the top directory of the dataset.

        Returns
        -------
        RemoteContent or None
            `None` if the file is not annexed, if its content is present
            locally, or if git-annex is not available in the dataset (see
            ``init_annex``).  ``urls`` is empty if git-annex knows no http(s)
            URL for the content, although :meth:`open` may still read it from
            an S3 special remote with ``exporttree=yes``.
        """
        if self.annex is None:
            return None
        state, key = self.get_file_state(relpath)
        if state is not FileState.NO_CONTENT or key is None:
            return None
        return RemoteContent(key=key, urls=list(self.get_urls(str(key))))

    @methodtools.lru_cache(maxsize=1)
    def _get_exporttree_remotes(self) -> list[dict[str, str]]:
        """Get S3 exporttree remotes with public URLs.

        Parses the git-annex branch remote.log once (cached per
        DatasetAdapter instance) to find S3 special remotes configured
        with ``exporttree=yes`` and a usable ``publicurl``.

        Workaround for legacy datasets that lack proper versioned S3 URLs in
        their git-annex metadata.  See
        https://github.com/OpenNeuroOrg/openneuro/issues/3875
        """
        try:
            result = subprocess.run(
                ["git", "-C", str(self.path), "show", "git-annex:remote.log"],
                capture_output=True,
                text=True,
                check=True,
            )
        except subprocess.CalledProcessError:
            lgr.debug("Could not read git-annex:remote.log for %s", self.path)
            return []

        remotes: list[dict[str, str]] = []
        for line in result.stdout.strip().splitlines():
            if not line or line.startswith("#"):
                continue
            parts = line.split()
            if len(parts) < 2:
                continue
            uuid = parts[0]
            config: dict[str, str] = {}
            for token in parts[1:]:
                if "=" in token:
                    k, v = token.split("=", 1)
                    config[k] = v
            if (
                config.get("type") == "S3"
                and config.get("exporttree") == "yes"
                and config.get("publicurl", "no").startswith("http")
            ):
                remotes.append(
                    {
                        "uuid": uuid,
                        "publicurl": config["publicurl"].rstrip("/"),
                        "fileprefix": config.get("fileprefix", ""),
                        "bucket": config.get("bucket", ""),
                        "host": config.get("host", "s3.amazonaws.com"),
                    }
                )
        return remotes

    @staticmethod
    def _list_s3_versions(
        bucket: str,
        object_key: str,
        host: str = "s3.amazonaws.com",
    ) -> list[dict[str, Any]]:
        """List all S3 object versions for *object_key* in *bucket*.

        Uses anonymous credentials (for public buckets).
        """
        try:
            endpoint_url = f"https://{host}"  # noqa: E231
            client = boto3.client(
                "s3",
                endpoint_url=endpoint_url,
                config=BotocoreConfig(signature_version=UNSIGNED),
            )
            response = client.list_object_versions(Bucket=bucket, Prefix=object_key)
        except Exception as e:
            lgr.debug("Failed to list S3 versions for %s/%s: %s", bucket, object_key, e)
            return []

        versions: list[dict[str, Any]] = []
        for v in response.get("Versions", []):
            # Only include exact key matches (prefix query may return others)
            if v.get("Key") == object_key:
                versions.append(
                    {
                        "VersionId": v.get("VersionId", ""),
                        "Size": v.get("Size", 0),
                        "ETag": v.get("ETag", ""),
                        "IsLatest": v.get("IsLatest", False),
                    }
                )
        return versions

    @staticmethod
    def _match_s3_version(
        versions: list[dict[str, Any]], expected_size: int
    ) -> Optional[str]:
        """Match the correct S3 object version by file size.

        Returns the matched versionId, or ``None`` if no version matches.
        Raises ``ValueError`` if multiple versions match by size but have
        different ETags (ambiguous content — refuse to guess).
        """
        matches = [v for v in versions if v["Size"] == expected_size]
        if not matches:
            return None
        if len(matches) == 1:
            return str(matches[0]["VersionId"])
        # Multiple matches — check ETags
        etags = {v["ETag"] for v in matches}
        if len(etags) == 1:
            # Same content uploaded multiple times; prefer the latest
            for v in matches:
                if v["IsLatest"]:
                    return str(v["VersionId"])
            return str(matches[0]["VersionId"])
        raise ValueError(
            f"Ambiguous S3 versions: {len(matches)} versions match size "
            f"{expected_size} but have {len(etags)} distinct ETags. "
            f"Cannot determine correct version."
        )

    def get_exporttree_urls(self, relpath: str, key: AnnexKey) -> Iterator[str]:
        """Yield versioned URLs for *relpath* on S3 exporttree remotes.

        Workaround for datasets lacking proper versioned URLs in git-annex
        metadata.  Constructs URLs from the remote's ``publicurl`` +
        ``fileprefix`` and resolves the correct S3 object version by matching
        ``key.size``.
        """
        remotes = self._get_exporttree_remotes()
        if not remotes:
            return

        for remote in remotes:
            publicurl = remote["publicurl"]
            fileprefix = remote["fileprefix"]
            bucket = remote["bucket"]
            host = remote["host"]
            object_key = f"{fileprefix}{relpath}"
            base_url = f"{publicurl}/{object_key}"

            if key.size is not None:
                versions = self._list_s3_versions(bucket, object_key, host)
                if versions:
                    try:
                        version_id = self._match_s3_version(versions, key.size)
                    except ValueError as e:
                        lgr.warning("%s: %s", relpath, e)
                        continue
                    if version_id:
                        yield f"{base_url}?versionId={version_id}"
                        continue
                    else:
                        lgr.debug(
                            "%s: no S3 version matches size %d at %s",
                            relpath,
                            key.size,
                            base_url,
                        )
                        continue

            # Fallback: no size info or version listing failed —
            # try unversioned URL (returns latest version).
            lgr.warning(
                "%s: falling back to unversioned S3 URL %s "
                "(cannot verify correct version)",
                relpath,
                base_url,
            )
            yield base_url

    def open(
        self,
        relpath: str,
        mode: str = "rb",
        encoding: str = "utf-8",
        errors: Optional[str] = None,
    ) -> IO:
        """Open a file of the dataset for reading

        Annexed files without local content are opened by the first configured
        backend that can handle them (see
        :meth:`~datalad_fuse.backends.Backend.can_handle`), trying each
        candidate URL in turn; if none of them works, the next backend is
        tried.

        Parameters
        ----------
        relpath : str
            Path of the file relative to the top directory of the dataset.
        mode : str
            ``"rb"`` (default) to get a binary file object, ``"r"`` or
            ``"rt"`` to get a text file object.
        encoding : str
            Encoding to use in text mode.
        errors : str, optional
            How to handle encoding errors in text mode, as for :func:`open`.

        Returns
        -------
        file object
            A seekable, read-only file object.  Files read from disk are
            regular Python file objects; files read from a URL are whatever
            the backend that opened them returns (an fsspec file object for
            the ``fsspec`` backend, a
            :class:`~datalad_fuse.remfile.RemfileWrapper` for ``remfile``).

        Raises
        ------
        NotImplementedError
            If ``mode`` is not one of the supported read modes.
        IOError
            If the content of an annexed file is not present locally and no
            backend could open any of its candidate URLs.
        """
        if mode not in ("r", "rb", "rt"):
            raise NotImplementedError("Only modes 'r', 'rb', and 'rt' are supported")
        if mode == "rb":
            kwargs: dict[str, Any] = {}
        else:
            kwargs = {"encoding": encoding, "errors": errors}
        fstate, key = self.get_file_state(relpath)
        if fstate is FileState.NOT_ANNEXED:
            lgr.debug("%s: not under annex", relpath)
        else:
            lgr.debug(
                "%s: under annex, %s content",
                relpath,
                "has" if fstate is FileState.HAS_CONTENT else "does not have",
            )
        if fstate is FileState.NO_CONTENT:
            if self.annex_disabled:
                raise IOError(
                    f"Cannot read content of {relpath} within {self.path}:"
                    " git-annex is not initialized"
                )
            # Primary URLs from git-annex whereis / remote paths, then S3
            # exporttree fallback URLs (legacy openneuro datasets that lack
            # proper versioned URLs in annex metadata).  Lazy, so the whereis /
            # examinekey / boto3 calls only happen when a backend actually asks
            # for URLs, and replayable, so a backend falling through to the next
            # one does not repeat them.
            fallback_urls: Iterator[str] = (
                self.get_exporttree_urls(relpath, key) if key is not None else iter([])
            )
            urls = replayable(chain(self.get_urls(str(key)), fallback_urls))
            # Walk the backend chain; fall through to next backend on failure
            last_error: Optional[Exception] = None
            for backend in self._backends:
                if not backend.can_handle(key, mode, relpath):
                    lgr.debug(
                        "%s: backend %s cannot handle (suffix=%s, mode=%s)",
                        relpath,
                        backend.name,
                        key.suffix if key else None,
                        mode,
                    )
                    continue
                lgr.debug("%s: opening via backend %s", relpath, backend.name)
                for url in urls():
                    try:
                        lgr.debug(
                            "%s: trying URL %s (backend=%s)",
                            relpath,
                            url,
                            backend.name,
                        )
                        return backend.open_url(url, mode, **kwargs)
                    except FileNotFoundError as e:
                        lgr.debug(
                            "Failed to open %s at URL %s: %s",
                            relpath,
                            url,
                            str(e),
                        )
                        last_error = e
                    except Exception as e:
                        lgr.debug(
                            "%s: backend %s failed at URL %s: %s",
                            relpath,
                            backend.name,
                            url,
                            e,
                        )
                        last_error = e
                # All URLs failed for this backend — try the next one
                lgr.debug(
                    "%s: backend %s exhausted all URLs, trying next",
                    relpath,
                    backend.name,
                )
            # No backend succeeded
            raise IOError(
                f"Could not open {relpath} within {self.path}"
                f" (backends={','.join(b.name for b in self._backends)})"
            ) from last_error
        else:
            lgr.debug("%s: opening directly", relpath)
            return open(self.path / relpath, mode, **kwargs)  # type: ignore[return-value]

    def clear(self) -> None:
        """Remove the on-disk caches of the dataset (only if ``caching``)"""
        for backend in self._backends:
            backend.clear()


class RemoteFilesystemAdapter:
    """Read access to the files of a dataset and its installed subdatasets.

    Each path is mapped to the (sub)dataset containing it, and a
    :class:`DatasetAdapter` is created for that dataset on first use.  Use it
    as a context manager, so that the ``git annex`` processes started for the
    datasets are stopped on exit.

    Parameters
    ----------
    root : str or Path
        Top directory of the (super)dataset.
    caching : bool
        Passed to each :class:`DatasetAdapter`.
    mode_transparent : bool
        Passed to each :class:`DatasetAdapter`.
    init_annex : bool
        Passed to each :class:`DatasetAdapter`.
    backends : str, optional
        Passed to each :class:`DatasetAdapter`.

    Notes
    -----
    Use an absolute ``root``, and absolute paths under it for the methods.
    Paths relative to ``root`` or to the current directory are not supported.
    """

    def __init__(
        self,
        root: str | Path,
        caching: bool,
        mode_transparent: bool = False,
        init_annex: bool = True,
        backends: Optional[str] = None,
    ) -> None:
        self.root = Path(root)
        self.mode_transparent = mode_transparent
        self.caching = caching
        self.init_annex = init_annex
        self.backends = backends
        self.datasets: dict[Path, DatasetAdapter] = {}

    def __enter__(self) -> RemoteFilesystemAdapter:
        return self

    def __exit__(
        self,
        _exc_type: Optional[type[BaseException]],
        _exc_val: Optional[BaseException],
        _exc_tb: Optional[TracebackType],
    ) -> None:
        for ds in self.datasets.values():
            ds.close()
        self.datasets.clear()

    @methodtools.lru_cache(maxsize=CACHE_SIZE)
    # TODO: optimize "caching" more since for all files under the same directory
    # they all would belong to the same dataset
    def get_dataset_path(self, path: str | Path) -> Path:
        """Return the top directory of the (sub)dataset containing ``path``"""
        path = Path(self.root, path)
        dspath = get_dataset_root(path)
        if dspath is None:
            raise ValueError(f"Path not under DataLad: {path}")
        dspath = Path(dspath)
        assert isinstance(dspath, Path)
        try:
            dspath.relative_to(self.root)
        except ValueError:
            raise ValueError(f"Path not under root dataset: {path}")
        return dspath

    def resolve_dataset(self, filepath: str | Path) -> tuple[DatasetAdapter, str]:
        """Return the adapter for the dataset containing ``filepath``

        Returns
        -------
        tuple of (DatasetAdapter, str)
            The adapter, and the path of ``filepath`` relative to the
            dataset's top directory.
        """
        dspath = self.get_dataset_path(filepath)
        try:
            dsap = self.datasets[dspath]
        except KeyError:
            dsap = self.datasets[dspath] = DatasetAdapter(
                dspath,
                mode_transparent=self.mode_transparent,
                caching=self.caching,
                init_annex=self.init_annex,
                backends=self.backends,
            )
        relpath = str(Path(filepath).relative_to(dspath))
        return dsap, relpath

    def open(
        self,
        filepath: str | Path,
        mode: str = "rb",
        encoding: str = "utf-8",
        errors: Optional[str] = None,
    ) -> IO:
        """Open a file for reading; see :meth:`DatasetAdapter.open`"""
        dsap, relpath = self.resolve_dataset(filepath)
        lgr.debug(
            "%s: path resolved to %s in dataset at %s", filepath, relpath, dsap.path
        )
        return dsap.open(relpath, mode=mode, encoding=encoding, errors=errors)

    def get_file_state(
        self, filepath: str | Path
    ) -> tuple[FileState, Optional[AnnexKey]]:
        """Return state and key of a file; see `DatasetAdapter.get_file_state`"""
        dsap, relpath = self.resolve_dataset(filepath)
        return cast(Tuple[FileState, Optional[AnnexKey]], dsap.get_file_state(relpath))

    def get_remote_content(self, filepath: str | Path) -> Optional[RemoteContent]:
        """Return the key and the URLs of the content of an annexed file that
        is not present locally; see :meth:`DatasetAdapter.get_remote_content`"""
        dsap, relpath = self.resolve_dataset(filepath)
        return dsap.get_remote_content(relpath)

    def is_under_annex(self, filepath: str | Path) -> bool:
        """Tell whether a file is annexed"""
        dsap, relpath = self.resolve_dataset(filepath)
        fstate, _ = dsap.get_file_state(relpath)
        return fstate is not FileState.NOT_ANNEXED

    def get_commit_datetime(self, filepath: str | Path) -> datetime:
        """Return the date of ``HEAD`` in the dataset containing ``filepath``"""
        dsap, _ = self.resolve_dataset(filepath)
        return dsap.commit_dt


def get_shared_adapter(
    caching: bool,
    mode_transparent: bool = False,
    init_annex: bool = True,
    backends: Optional[str] = None,
) -> RemoteFilesystemAdapter:
    """Return a :class:`RemoteFilesystemAdapter` for the files of any dataset,
    shared by all callers passing the same options

    The adapter is rooted at the filesystem root, so it takes the absolute path
    of any file, and it is closed when the Python interpreter exits normally
    (see :mod:`atexit`).  This suits code, such as a library, that opens files
    over a long time and so cannot use an adapter as a context manager.

    Parameters
    ----------
    caching : bool
        Passed to the :class:`RemoteFilesystemAdapter`.
    mode_transparent : bool
        Passed to the :class:`RemoteFilesystemAdapter`.
    init_annex : bool
        Passed to the :class:`RemoteFilesystemAdapter`.
    backends : str, optional
        Passed to the :class:`RemoteFilesystemAdapter`.
    """
    # Cached on all the options, however they were passed
    return _get_shared_adapter(caching, mode_transparent, init_annex, backends)


@cache
def _get_shared_adapter(
    caching: bool, mode_transparent: bool, init_annex: bool, backends: Optional[str]
) -> RemoteFilesystemAdapter:
    adapter = RemoteFilesystemAdapter(
        Path(os.path.abspath(os.sep)),
        caching=caching,
        mode_transparent=mode_transparent,
        init_annex=init_annex,
        backends=backends,
    )
    atexit.register(adapter.__exit__, None, None, None)
    return adapter
