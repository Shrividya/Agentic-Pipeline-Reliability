import os
import time

from apr.core.retention import discard, sweep

HOUR = 3600


def _file(path, age_hours=0.0):
    path.write_text("[]")
    t = time.time() - age_hours * HOUR
    os.utime(path, (t, t))
    return path


def test_sweep_removes_only_old_json_files(tmp_path):
    old = _file(tmp_path / "old.json", age_hours=30)
    new = _file(tmp_path / "new.json", age_hours=1)
    other = _file(tmp_path / "notes.txt", age_hours=30)
    sub = tmp_path / "nested"
    sub.mkdir()
    nested = _file(sub / "old.json", age_hours=30)
    assert sweep(tmp_path, 24) == 1
    assert not old.exists()
    assert new.exists() and other.exists() and nested.exists()


def test_sweep_ignores_symlinks_and_a_missing_directory(tmp_path):
    target = _file(tmp_path / "keep.json", age_hours=1)
    outside = _file(tmp_path.parent / f"{tmp_path.name}-outside.json", age_hours=100)
    link = tmp_path / "link.json"
    link.symlink_to(outside)
    assert sweep(tmp_path, 24) == 0 and outside.exists() and link.is_symlink() and target.exists()
    assert sweep(tmp_path / "does-not-exist", 24) == 0


def test_discard_removes_a_file_inside_the_directory(tmp_path):
    f = _file(tmp_path / "run.json")
    assert discard(str(f), tmp_path) is True and not f.exists()
    assert discard(str(f), tmp_path) is False  # already gone is not an error


def test_discard_refuses_paths_outside_the_directory(tmp_path):
    data = tmp_path / "data"
    data.mkdir()
    outside = _file(tmp_path / "secret.json")
    assert discard(str(outside), data) is False
    assert discard(str(data / ".." / "secret.json"), data) is False  # traversal
    assert outside.exists()
