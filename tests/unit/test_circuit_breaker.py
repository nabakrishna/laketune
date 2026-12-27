import sys
import types

from laketune.decision.circuit_breaker import (
    compute_ratio,
    compute_wa_ratio_for_table,
    evaluate_circuit,
)


def test_compute_ratio_normal():
    assert compute_ratio(300, 100) == 3.0


def test_compute_ratio_zero_net_new_and_zero_rewritten():
    assert compute_ratio(0, 0) == 0.0


def test_compute_ratio_zero_net_new_with_rewritten():
    assert compute_ratio(500, 0) == float("inf")


def test_compute_ratio_negative_net_new_treated_as_zero_branch():
    assert compute_ratio(500, -10) == float("inf")


def test_evaluate_circuit_open():
    is_open, ratio = evaluate_circuit(400, 100, 3.0)
    assert is_open is True
    assert ratio == 4.0


def test_evaluate_circuit_closed():
    is_open, ratio = evaluate_circuit(200, 100, 3.0)
    assert is_open is False
    assert ratio == 2.0


def test_evaluate_circuit_exactly_at_limit_is_closed():
    is_open, ratio = evaluate_circuit(300, 100, 3.0)
    assert is_open is False
    assert ratio == 3.0


def test_compute_wa_ratio_for_table_queries_db(monkeypatch):
    fake_db = types.ModuleType("laketune.db")
    fake_db.fetch_one = lambda sql, params: {"total_rewritten": 450}
    monkeypatch.setitem(sys.modules, "laketune.db", fake_db)
    ratio = compute_wa_ratio_for_table("11111111-1111-1111-1111-111111111111", 150)
    assert ratio == 3.0
