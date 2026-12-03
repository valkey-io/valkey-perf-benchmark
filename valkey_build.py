"""Build Valkey from source for benchmarking."""

import logging
import shutil
import subprocess
import time
from pathlib import Path
from typing import Iterable, List, Optional

from utils.git_utils import resolve_ref

# Name of the file, inside the Valkey tree's git dir, recording what the last
# framework build compiled: commit, TLS mode and build_args.
BUILD_STAMP = "vpb-build-stamp"


class ServerBuilder:
    """Compile Valkey for a specific commit."""

    def __init__(
        self,
        commit_id: str,
        tls_mode: bool,
        valkey_path: str,
        build_args: Optional[List[str]] = None,
    ) -> None:
        self.commit_id = commit_id
        self.tls_mode = tls_mode
        self.build_args = list(build_args or [])
        self.repo_url = "https://github.com/valkey-io/valkey.git"
        self.valkey_dir = Path(valkey_path)

    def _run(self, command: Iterable[str], cwd: Optional[Path] = None) -> None:
        """Execute a command with optional check and fail loudly if needed."""
        cmd_list = list(command)
        cmd_str = " ".join(command)
        logging.info(f"Running: {cmd_str}")
        try:
            subprocess.run(cmd_list, check=True, cwd=cwd)
        except subprocess.CalledProcessError:
            logging.exception(
                f"Command failed with CalledProcessError while running: {cmd_str}"
            )
        except Exception:
            logging.exception(f"Unexpected error while running: {cmd_str}")

    def clone_and_checkout(self) -> None:
        # If valkey_path exists, assume it has all the commits we need and skip cloning
        if self.valkey_dir.exists() and (self.valkey_dir / ".git").exists():
            logging.info(f"Using existing Valkey repository at {self.valkey_dir}")
        else:
            # Only clone if directory doesn't exist
            logging.info(f"Cloning Valkey repo into {self.valkey_dir}...")
            self._run(["git", "clone", self.repo_url, str(self.valkey_dir)])

        if self.commit_id == "HEAD":
            return

        # Resolve and checkout the commit_id
        logging.info(f"Checking out commit: {self.commit_id}")
        try:
            sha = resolve_ref(self.commit_id, self.valkey_dir)
            self._run(["git", "checkout", sha], cwd=self.valkey_dir)
        except (subprocess.CalledProcessError, RuntimeError) as e:
            logging.warning(f"Failed to checkout {self.commit_id}: {e}")

    def _git(self, *args: str) -> Optional[str]:
        """Return a git command's stdout in the Valkey tree, or None if it fails."""
        try:
            result = subprocess.run(
                ["git", *args],
                cwd=self.valkey_dir,
                capture_output=True,
                text=True,
                check=True,
            )
        except (subprocess.CalledProcessError, OSError):
            return None
        return result.stdout.strip()

    def _build_stamp(self) -> Optional[str]:
        """Describe what a build of the tree as it is now would be.

        None when the tree has uncommitted changes to tracked files, because
        the commit alone then does not say what would be compiled.
        """
        head = self._git("rev-parse", "HEAD")
        dirty = self._git("status", "--porcelain", "--untracked-files=no")
        if not head or dirty is None or dirty:
            return None
        args = " ".join(self.build_args)
        return f"{head} tls={'yes' if self.tls_mode else 'no'} args={args}\n"

    def _stamp_file(self) -> Optional[Path]:
        """Return where the last build's stamp lives, inside the tree's git dir."""
        path = self._git("rev-parse", "--git-path", BUILD_STAMP)
        if not path:
            return None
        path = Path(path)
        return path if path.is_absolute() else self.valkey_dir / path

    def build(self) -> None:
        """Check out the commit and build it, unless that build is already there.

        The build is skipped when src/valkey-server exists and the stamp the
        last build left records the same commit, TLS mode and build_args on a
        tree without uncommitted changes, so a loop of runs against one
        --valkey-path does not run make distclean and a full build each time.
        """
        self.clone_and_checkout()
        binary = self.valkey_dir / "src" / "valkey-server"
        stamp = self._build_stamp() if binary.exists() else None
        stamp_file = self._stamp_file() if stamp else None
        if stamp_file and stamp_file.is_file() and stamp_file.read_text() == stamp:
            logging.info(f"Valkey is already built for {stamp.strip()}, skipping")
            return

        # A stamp left from an older build must not survive a failed rebuild.
        old_stamp = stamp_file or self._stamp_file()
        if old_stamp:
            old_stamp.unlink(missing_ok=True)

        logging.info(f"Building with TLS {'enabled' if self.tls_mode else 'disabled'}")
        self._run(["make", "distclean"], cwd=self.valkey_dir)
        if self.tls_mode:
            self._run(
                ["make", "BUILD_TLS=yes", *self.build_args, "-j"], cwd=self.valkey_dir
            )
            self._run(["./utils/gen-test-certs.sh"], cwd=self.valkey_dir)
        else:
            self._run(["make", *self.build_args, "-j"], cwd=self.valkey_dir)

        # _run logs failures instead of raising, so stamp only a build that
        # produced a server binary.
        if binary.exists():
            stamp, stamp_file = self._build_stamp(), self._stamp_file()
            if stamp and stamp_file:
                stamp_file.write_text(stamp)

    def terminate_valkey(self) -> None:
        """Terminate all valkey processes."""
        logging.info("Terminating any running Valkey server processes...")
        try:
            subprocess.run(["pkill", "-f", "valkey-server"], check=True)
            logging.info("Valkey processes terminated.")
        except subprocess.CalledProcessError as e:
            if e.returncode == 1:
                logging.info("No Valkey processes found to terminate.")
            else:
                logging.warning(f"pkill failed with exit code {e.returncode}")
        except Exception as e:
            logging.warning(f"Failed to terminate Valkey processes: {e}")
        time.sleep(2)

    def terminate_and_clean_valkey(self) -> None:
        """Terminate all valkey processes and delete the cloned Valkey directory."""
        self.terminate_valkey()
        if self.valkey_dir.exists():
            logging.info(f"Removing Valkey directory {self.valkey_dir}")
            shutil.rmtree(self.valkey_dir)
