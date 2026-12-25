"""Hot-reloadable cookie store with atomic persistence and mtime-based file watching."""

from __future__ import annotations

import os
import tempfile
import threading
from collections.abc import Callable
from datetime import datetime
from pathlib import Path
from typing import Any, Literal

from loguru import logger

CookieSource = Literal["none", "env", "file", "runtime"]

_MAX_MASKED_KEYS = 8


def normalize_cookie(raw: str | None) -> str | None:
    """Normalize and validate a Cookie header value.

    Strips surrounding whitespace and an optional leading ``Cookie:`` prefix so values
    copied directly from browser DevTools work without manual editing.

    Raises:
        ValueError: If the normalized value contains CR/LF characters.
    """
    if raw is None:
        return None
    cleaned = raw.strip()
    if not cleaned:
        return None
    if cleaned.lower().startswith("cookie:"):
        cleaned = cleaned[7:].strip()
    if not cleaned:
        return None
    if "\r" in cleaned or "\n" in cleaned:
        raise ValueError("Cookie must not contain newline characters")
    return cleaned


def extract_cookie_keys(cookie: str | None) -> list[str]:
    """Extract ordered, unique cookie attribute names without exposing values."""
    if not cookie:
        return []
    keys: list[str] = []
    seen: set[str] = set()
    for part in cookie.split(";"):
        segment = part.strip()
        if not segment or "=" not in segment:
            continue
        name = segment.split("=", 1)[0].strip()
        if name and name not in seen:
            seen.add(name)
            keys.append(name)
    return keys


def mask_cookie(cookie: str | None) -> str | None:
    """Return a secret-free summary of a Cookie string for status displays and logs."""
    if not cookie:
        return None
    keys = extract_cookie_keys(cookie)
    if not keys:
        return "***"
    shown = [f"{key}=***" for key in keys[:_MAX_MASKED_KEYS]]
    if len(keys) > _MAX_MASKED_KEYS:
        shown.append(f"...(+{len(keys) - _MAX_MASKED_KEYS})")
    return "; ".join(shown)


class CookieStore:
    """Thread-safe hot-reloadable cookie store for a single provider.

    Resolution priority:
    1. Runtime update via ``set_cookie`` (persisted to ``file_path`` by default).
    2. Non-empty cookie file at ``file_path`` (auto-reloaded when mtime or size changes).
    3. Fallback ``env_cookie`` supplied via environment configuration.
    """

    def __init__(
        self,
        provider_name: str,
        *,
        env_cookie: str | None = None,
        file_path: Path | None = None,
        on_change: Callable[[str], Any] | None = None,
    ) -> None:
        self.provider_name = provider_name
        self.file_path = file_path
        self._on_change = on_change
        self._lock = threading.RLock()

        try:
            self._env_cookie = normalize_cookie(env_cookie)
        except ValueError:
            logger.warning(
                f"Ignoring invalid {provider_name} env cookie (contains newline characters)"
            )
            self._env_cookie = None

        self._cookie: str | None = None
        self._source: CookieSource = "none"
        self._updated_at: datetime | None = None
        self._last_stat: tuple[int, int] | None = None

        self._load_initial()

    def set_on_change(self, callback: Callable[[str], Any] | None) -> None:
        """Register or replace the callback invoked when a new non-empty cookie is applied."""
        with self._lock:
            self._on_change = callback

    def _load_initial(self) -> None:
        with self._lock:
            if self.file_path is not None:
                loaded = self._try_load_file_locked(is_initial=True)
                if loaded:
                    return
            if self._env_cookie:
                self._cookie = self._env_cookie
                self._source = "env"
                self._updated_at = None
            else:
                self._cookie = None
                self._source = "none"
                self._updated_at = None

    def _try_load_file_locked(self, *, is_initial: bool) -> bool:
        """Inspect ``file_path`` and load it if present and changed. Caller holds ``_lock``."""
        if self.file_path is None:
            return False
        try:
            st = self.file_path.stat()
        except FileNotFoundError:
            if not is_initial and self._source == "file":
                self._last_stat = None
                if self._env_cookie:
                    self._cookie = self._env_cookie
                    self._source = "env"
                else:
                    self._cookie = None
                    self._source = "none"
                self._updated_at = datetime.now().astimezone()
                logger.info(
                    f"Cookie file removed for {self.provider_name}; "
                    f"reverted to source={self._source}"
                )
                return True
            self._last_stat = None
            return False
        except OSError as exc:
            logger.warning(f"Failed to stat cookie file for {self.provider_name}: {exc}")
            return False

        sig = (st.st_mtime_ns, st.st_size)
        if not is_initial and sig == self._last_stat:
            return False

        try:
            raw = self.file_path.read_text(encoding="utf-8", errors="replace")
        except OSError as exc:
            logger.warning(f"Failed to read cookie file for {self.provider_name}: {exc}")
            return False

        try:
            normalized = normalize_cookie(raw)
        except ValueError:
            self._last_stat = sig
            logger.warning(
                f"Ignoring invalid cookie file for {self.provider_name} "
                f"(contains newline characters)"
            )
            return False

        self._last_stat = sig
        if not normalized:
            if not is_initial and self._source == "file":
                if self._env_cookie:
                    self._cookie = self._env_cookie
                    self._source = "env"
                else:
                    self._cookie = None
                    self._source = "none"
                self._updated_at = datetime.now().astimezone()
                logger.info(
                    f"Cookie file cleared for {self.provider_name}; "
                    f"reverted to source={self._source}"
                )
                return True
            return False

        changed = (normalized != self._cookie) or (self._source != "file")
        self._cookie = normalized
        self._source = "file"
        self._updated_at = datetime.fromtimestamp(st.st_mtime).astimezone()
        if not is_initial and changed:
            keys = extract_cookie_keys(normalized)
            logger.info(
                f"Hot-reloaded {self.provider_name} cookie from file "
                f"(keys={keys}, len={len(normalized)})"
            )
        return changed or is_initial

    def reload_if_changed(self) -> bool:
        """Reload from ``file_path`` if it changed on disk; invoke callback on new non-empty cookie."""
        callback: Callable[[str], Any] | None = None
        changed_to_non_empty = False
        with self._lock:
            if self.file_path is None:
                return False
            prev_cookie = self._cookie
            changed = self._try_load_file_locked(is_initial=False)
            if changed and self._cookie and self._cookie != prev_cookie:
                callback = self._on_change
                changed_to_non_empty = True

        if changed_to_non_empty and callback is not None:
            callback(self.provider_name)
        return changed

    def get_cookie(self) -> str | None:
        """Return the active cookie, hot-reloading from disk first if the file changed."""
        self.reload_if_changed()
        with self._lock:
            return self._cookie

    def set_cookie(
        self,
        raw_cookie: str,
        *,
        persist: bool = True,
        notify: bool = True,
    ) -> dict[str, Any]:
        """Validate, apply, and optionally persist a new cookie at runtime.

        Raises:
            ValueError: If ``raw_cookie`` is empty or contains CR/LF characters.
        """
        normalized = normalize_cookie(raw_cookie)
        if not normalized:
            raise ValueError("Cookie must not be empty")

        callback: Callable[[str], Any] | None = None
        with self._lock:
            if persist and self.file_path is not None:
                self._write_file_atomic(self.file_path, normalized)
                st = self.file_path.stat()
                self._last_stat = (st.st_mtime_ns, st.st_size)
                self._source = "file"
            else:
                if self.file_path is not None:
                    try:
                        st = self.file_path.stat()
                        self._last_stat = (st.st_mtime_ns, st.st_size)
                    except OSError:
                        self._last_stat = None
                self._source = "runtime"

            self._cookie = normalized
            self._updated_at = datetime.now().astimezone()
            if notify:
                callback = self._on_change

            keys = extract_cookie_keys(normalized)
            logger.info(
                f"Updated {self.provider_name} cookie "
                f"(source={self._source}, keys={keys}, len={len(normalized)})"
            )

        if callback is not None:
            callback(self.provider_name)
        return self.get_status()

    def clear_cookie(self, *, remove_file: bool = True) -> dict[str, Any]:
        """Clear the active cookie and optionally remove the persisted cookie file."""
        with self._lock:
            if remove_file and self.file_path is not None:
                try:
                    self.file_path.unlink(missing_ok=True)
                except OSError as exc:
                    logger.warning(f"Failed to remove cookie file for {self.provider_name}: {exc}")
                self._last_stat = None
            elif self.file_path is not None:
                try:
                    st = self.file_path.stat()
                    self._last_stat = (st.st_mtime_ns, st.st_size)
                except OSError:
                    self._last_stat = None

            self._cookie = None
            self._source = "none"
            self._updated_at = datetime.now().astimezone()
            logger.info(f"Cleared {self.provider_name} cookie (remove_file={remove_file})")
        return self.get_status()

    def get_status(self) -> dict[str, Any]:
        """Return non-sensitive metadata describing the active cookie."""
        self.reload_if_changed()
        with self._lock:
            cookie = self._cookie
            file_exists = bool(self.file_path is not None and self.file_path.exists())
            return {
                "provider": self.provider_name,
                "configured": bool(cookie),
                "source": self._source,
                "length": len(cookie) if cookie else 0,
                "keys": extract_cookie_keys(cookie),
                "masked": mask_cookie(cookie),
                "updated_at": self._updated_at.isoformat() if self._updated_at else None,
                "file_path": str(self.file_path) if self.file_path is not None else None,
                "file_exists": file_exists,
            }

    @staticmethod
    def _write_file_atomic(target: Path, content: str) -> None:
        target.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{target.name}.",
            suffix=".tmp",
            dir=str(target.parent),
        )
        tmp_path = Path(tmp_name)
        try:
            try:
                os.chmod(tmp_path, 0o600)
            except OSError:
                pass
            with os.fdopen(fd, "w", encoding="utf-8") as fh:
                fh.write(content + "\n")
                fh.flush()
                os.fsync(fh.fileno())
            os.replace(tmp_path, target)
        except Exception:
            try:
                tmp_path.unlink(missing_ok=True)
            except OSError:
                pass
            raise
