"""The TL-Store adapter wheel may be a stable release or a pre-release; any other file name is refused."""

import importlib.util
from pathlib import Path


def _load():
    path = Path(__file__).resolve().parents[1] / "deploy" / "generic_build.py"
    spec = importlib.util.spec_from_file_location("generic_build_under_test", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def test_adapter_wheel_name_accepts_stable_and_prerelease_cp313_linux_amd64():
    pattern = _load()._TL_STORE
    suffix = "-cp313-cp313-manylinux_2_34_x86_64.whl"
    assert pattern.fullmatch("tl_store-0.2.1a15" + suffix)[1] == "0.2.1a15"
    assert pattern.fullmatch("tl_store-0.2.8" + suffix)[1] == "0.2.8"


def test_adapter_wheel_name_still_refuses_other_platforms_and_shapes():
    pattern = _load()._TL_STORE
    for name in ("tl_store-0.2.8-cp312-cp312-manylinux_2_34_x86_64.whl",
                 "tl_store-0.2.8-cp313-cp313-macosx_11_0_arm64.whl",
                 "tl_store-0.2.8rc1-cp313-cp313-manylinux_2_34_x86_64.whl",
                 "tl_store-0.2-cp313-cp313-manylinux_2_34_x86_64.whl"):
        assert pattern.fullmatch(name) is None, name
