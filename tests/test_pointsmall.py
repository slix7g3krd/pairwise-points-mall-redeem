import pytest
import fullstack.pointsmall as mod

CASES = [
    ("ptm_atomic_deduct", (1,)),
    ("ptm_realtime_balance", (1,)),
    ("ptm_refund_points", (1,)),
    ("ptm_stock_query", (1,)),
    ("ptm_daily_limit", (1,)),
    ("ptm_order_flow", (1,)),
    ("load_pointsmall", (1,)),
    ("build_pointsmall", (1,)),
    ("render_pointsmall", (1,)),
    ("validate_pointsmall", (1,)),
    ("metrics_pointsmall", (1,)),
    ("audit_pointsmall", (1,)),
    ("fallback_pointsmall", (1,)),
    ("determinism_pointsmall", (1,)),
    ("replay_pointsmall", (1,)),
]

@pytest.mark.parametrize("fn_name,args", CASES)
def test_contract(fn_name, args):
    fn = getattr(mod, fn_name)
    assert fn(*args) is not None
