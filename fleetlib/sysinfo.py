"""Facts about this machine (CPUs, RAM, labels) and stopping a process tree. Linux is tested; the macOS and Windows branches are written from the
documentation and have not been run (docs/plan.md)."""
from __future__ import annotations

import os
import platform
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

WINDOWS = os.name == "nt"


def cpu_count():
    try:
        return len(os.sched_getaffinity(0))
    except (AttributeError, OSError):
        return os.cpu_count() or 1


def _meminfo():
    out = {}
    with open("/proc/meminfo") as f:
        for line in f:
            k, _, v = line.partition(":")
            out[k] = int(v.split()[0]) * 1024
    return out


class _MemStatus:  # Windows GlobalMemoryStatusEx
    @staticmethod
    def read():
        import ctypes

        class MEMORYSTATUSEX(ctypes.Structure):
            _fields_ = [("dwLength", ctypes.c_ulong), ("dwMemoryLoad", ctypes.c_ulong), ("ullTotalPhys", ctypes.c_ulonglong),
                        ("ullAvailPhys", ctypes.c_ulonglong), ("ullTotalPageFile", ctypes.c_ulonglong), ("ullAvailPageFile", ctypes.c_ulonglong),
                        ("ullTotalVirtual", ctypes.c_ulonglong), ("ullAvailVirtual", ctypes.c_ulonglong), ("sullAvailExtendedVirtual", ctypes.c_ulonglong)]
        m = MEMORYSTATUSEX()
        m.dwLength = ctypes.sizeof(m)
        ctypes.windll.kernel32.GlobalMemoryStatusEx(ctypes.byref(m))
        return m.ullTotalPhys, m.ullAvailPhys


def mem_total_gb():
    try:
        if WINDOWS:
            return _MemStatus.read()[0] / 2 ** 30
        if sys.platform == "darwin":
            return int(subprocess.check_output(["sysctl", "-n", "hw.memsize"], timeout=10)) / 2 ** 30
        return _meminfo()["MemTotal"] / 2 ** 30
    except Exception:
        return None


def mem_free_gb():
    """Free physical RAM (what a new process can use without swapping), or None when it cannot be measured. In WSL this is the VM's memory, not the host's."""
    try:
        if WINDOWS:
            return _MemStatus.read()[1] / 2 ** 30
        if sys.platform == "darwin":
            out = subprocess.check_output(["vm_stat"], timeout=10).decode()
            page = int(out.split("page size of")[1].split()[0])
            pages = {k.strip(): int(v.strip().rstrip(".")) for k, _, v in (l.partition(":") for l in out.splitlines()[1:]) if v.strip().rstrip(".").isdigit()}
            return (pages.get("Pages free", 0) + pages.get("Pages inactive", 0) + pages.get("Pages speculative", 0)) * page / 2 ** 30
        m = _meminfo()
        return m.get("MemAvailable", m.get("MemFree", 0)) / 2 ** 30
    except Exception:
        return None


def is_wsl():
    try:
        return "microsoft" in Path("/proc/version").read_text().lower()
    except OSError:
        return False


def auto_labels(gpu=0):
    osname = {"linux": "linux", "darwin": "darwin", "win32": "windows"}.get(sys.platform, sys.platform)
    labels = ["os:" + osname, "arch:" + platform.machine().lower(), "host:" + socket.gethostname().lower()]
    if is_wsl():
        labels.append("wsl")
    if not WINDOWS:
        labels.append("sh")  # string commands run under /bin/sh here (a Windows worker has it only with a configured `shell`)
    if gpu:
        labels.append("gpu")
    labels += ["has:" + tool for tool in ("java", "git", "rclone", "codex", "claude") if shutil.which(tool)]  # what jobs here can call
    return labels


def nvidia_gpus():
    """How many NVIDIA GPUs `nvidia-smi` lists (0 without it). Other GPUs (AMD/ROCm, Apple) are set in the worker's config."""
    if not shutil.which("nvidia-smi"):
        return 0
    try:
        out = subprocess.run(["nvidia-smi", "-L"], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, timeout=20).stdout.decode("utf-8", "replace")
        return sum(1 for line in out.splitlines() if line.startswith("GPU "))
    except Exception:
        return 0


def probe_labels(probe_dirs):
    """{"run": "/path/runs"} -> ["run:<each subdirectory>"]: the state this machine holds, published as labels."""
    out = []
    for prefix, d in sorted((probe_dirs or {}).items()):
        try:
            out += ["%s:%s" % (prefix, p.name) for p in sorted(Path(os.path.expanduser(d)).iterdir()) if p.is_dir() and not p.name.startswith(".")]
        except OSError:
            pass
    return out


# -------------------------------------------------------------------------------------------------- processes

def become_subreaper():
    """Linux: orphaned descendants are re-parented to this process instead of init, so a later stop still finds them. Best effort."""
    if sys.platform.startswith("linux"):
        try:
            import ctypes
            ctypes.CDLL(None, use_errno=True).prctl(36, 1, 0, 0, 0)  # PR_SET_CHILD_SUBREAPER
        except Exception:
            pass


def descendants(pid):
    """Every live descendant of pid (POSIX, through `ps`), whatever session or group it moved to. Take the snapshot before killing the parent: an orphan is
    re-parented and no longer found."""
    try:
        out = subprocess.check_output(["ps", "-e", "-o", "pid=", "-o", "ppid="], timeout=20).decode()
    except Exception:
        return []
    kids = {}
    for line in out.splitlines():
        parts = line.split()
        if len(parts) == 2 and parts[0].isdigit() and parts[1].isdigit():
            kids.setdefault(int(parts[1]), []).append(int(parts[0]))
    found, todo = [], [pid]
    while todo:
        for k in kids.get(todo.pop(), []):
            if k not in found:
                found.append(k)
                todo.append(k)
    return found


def _signal_all(pids, sig):
    for p in pids:
        try:
            os.kill(p, sig)
        except (ProcessLookupError, PermissionError):
            pass


def popen_group(argv, **kw):
    """Starts argv as the leader of its own process group (POSIX: its own session), so the whole tree can be stopped."""
    if WINDOWS:
        kw["creationflags"] = kw.get("creationflags", 0) | subprocess.CREATE_NEW_PROCESS_GROUP
    else:
        kw["start_new_session"] = True
    return subprocess.Popen(argv, **kw)


def stop_tree(proc, grace=20.0):
    """Ends proc (started by popen_group) and everything below it: a polite request, `grace` seconds, then a kill that also reaches descendants which
    left the group (bench.py puts its arena JVMs in a session of their own)."""
    if WINDOWS:
        # The whole tree at once, while its root is alive: taskkill /T walks the tree from the root, and after a polite signal killed only the root
        # (a JVM answers Ctrl-Break with a thread dump) the children could no longer be found. The polite way to stop a job is its stop_file.
        if proc.poll() is None:
            subprocess.call(["taskkill", "/PID", str(proc.pid), "/T", "/F"], stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        return
    tree = {p: _started(p) for p in descendants(proc.pid)}
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError):
        pass
    _signal_all(tree, signal.SIGTERM)
    t0 = time.monotonic()
    while time.monotonic() - t0 < grace:
        for p in descendants(proc.pid):
            tree.setdefault(p, _started(p))
        if proc.poll() is not None and not any(_alive(p) for p in tree):
            return
        time.sleep(0.2)
    for p in descendants(proc.pid):
        tree.setdefault(p, _started(p))
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError):
        pass
    _signal_all([p for p, born in tree.items() if _started(p) == born], signal.SIGKILL)  # not a pid that was reused meanwhile


def _started(pid):
    """When the process started (Linux: clock ticks since boot), to tell a process from a later one with the same pid. None where /proc is missing."""
    try:
        with open("/proc/%d/stat" % pid) as f:
            return f.read().rsplit(")", 1)[1].split()[19]
    except (OSError, IndexError):
        return None


def _alive(pid):
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    try:  # a zombie is not alive for our purpose
        with open("/proc/%d/stat" % pid) as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except (OSError, IndexError):
        return True


def popen_detached(argv, **kw):
    """Starts a process that must outlive its parent and its parent's terminal (the per-job runner)."""
    if not WINDOWS:
        return subprocess.Popen(argv, start_new_session=True, **kw)
    flags = subprocess.CREATE_NEW_PROCESS_GROUP | 0x08000000  # CREATE_NO_WINDOW: a hidden console of its own, so Ctrl-Break works below it
    try:
        return subprocess.Popen(argv, creationflags=flags | 0x01000000, **kw)  # CREATE_BREAKAWAY_FROM_JOB: out of the launcher's job object when allowed
    except OSError:
        return subprocess.Popen(argv, creationflags=flags, **kw)


def default_worker_name():
    return socket.gethostname().split(".")[0].lower() + ("-wsl" if is_wsl() else "")  # WSL shares its Windows host's name
