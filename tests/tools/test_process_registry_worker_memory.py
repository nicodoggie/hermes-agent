"""Config-to-systemd worker memory policy on Linux."""

import pytest

from hermes_constants import reset_hermes_home_override, set_hermes_home_override
from tools import process_registry as pr


@pytest.mark.platforms("linux")
@pytest.mark.parametrize(
    ("yaml_value", "ram_gib", "cgroup_gib", "legacy_mib", "expected_mib"),
    [
        (None, 32, None, None, 4096),
        ("8192", 32, None, None, 8192),
        ("2048", 32, None, None, 2048),
        ("8192", 12, None, None, 6144),
        ("8192", 32, 6, None, 6144),
        ("8192", None, None, None, 1024),
        ("8192", 32, None, "3072", 3072),
        ("8192", 32, None, "16384", 8192),
        ("true", 32, None, None, 4096),
        ('"8192"', 32, None, None, 4096),
        ("0", 32, None, None, 4096),
        ("512", None, 16, None, 512),
    ],
)
def test_worker_memory_from_profile_config(
    tmp_path, monkeypatch, yaml_value, ram_gib, cgroup_gib, legacy_mib, expected_mib
):
    mib = 1024 ** 2
    gib = 1024 * mib
    profile = tmp_path / "worker-profile"
    profile.mkdir()
    if yaml_value is not None:
        (profile / "config.yaml").write_text(
            f"terminal:\n  local_worker_memory_max_mib: {yaml_value}\n", encoding="utf-8"
        )
    if legacy_mib is None:
        monkeypatch.delenv("TERMINAL_LOCAL_MEMORY_MAX_MB", raising=False)
    else:
        monkeypatch.setenv("TERMINAL_LOCAL_MEMORY_MAX_MB", legacy_mib)

    read_text = pr.Path.read_text
    sysconf = pr.os.sysconf

    def read_memory_facts(path, *args, **kwargs):
        if str(path) == "/proc/self/cgroup":
            return "0::/test-worker-memory\n"
        if str(path) == "/sys/fs/cgroup/test-worker-memory/memory.max":
            return "max" if cgroup_gib is None else str(cgroup_gib * gib)
        return read_text(path, *args, **kwargs)

    def sysconf_memory(name):
        if name == "SC_PHYS_PAGES":
            if ram_gib is None:
                raise OSError("RAM size unavailable")
            return ram_gib * gib // 4096
        if name == "SC_PAGE_SIZE":
            return 4096
        return sysconf(name)

    monkeypatch.setattr(pr.Path, "read_text", read_memory_facts)
    monkeypatch.setattr(pr.os, "sysconf", sysconf_memory)
    token = set_hermes_home_override(profile)
    try:
        argv = pr._systemd_scope_argv("systemd-run", "worker-test", "/bin/true")
    finally:
        reset_hermes_home_override(token)

    assert f"MemoryMax={expected_mib * mib}" in argv
