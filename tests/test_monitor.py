import pytest

from cdc.monitor import slot_problems


@pytest.mark.parametrize("slot, expected", [
    ((True, "reserved", 1000), []),
    ((True, "reserved", None), []),  # no limit configured
    ((False, "reserved", 1000), ["stopped"]),
    ((True, "extended", 120), ["only 120 MB left"]),
    ((False, "lost", None), ["stopped", "journal lost"]),
    (None, ["never started"]),
])
def test_slot_problems(slot, expected):
    problems = slot_problems("erp", slot)
    assert len(problems) == len(expected) and all(text in problem for text, problem in zip(expected, problems))
