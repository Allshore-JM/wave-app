"""Plan section 116 round 2 (test site): TIDES_MODEL_PREFIX points the site at a preview run's model points."""
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
import tide_global as G  # noqa: E402


def test_the_preview_folder_only():
    assert G.model_prefix({}) == "tides/fes/v1"
    assert G.model_prefix({"TIDES_MODEL_PREFIX": "tides/fes/preview"}) == "tides/fes/preview"
    for bad in ("tides/fes/v2", "../x", "tides/fes/preview/../../secret", "http://x"):
        assert G.model_prefix({"TIDES_MODEL_PREFIX": bad}) == "tides/fes/v1", bad
