# -*- coding: utf-8 -*-
"""六类线上缺陷的回归测试（含并发场景）。"""

import threading

import pytest

from fullstack.pointsmall import (
    CANCELLED,
    COMPLETED,
    PENDING_SHIPMENT,
    SHIPPED,
    DailyLimitExceededError,
    IllegalOrderTransitionError,
    InsufficientPointsError,
    OutOfStockError,
    PointMall,
    audit_pointsmall,
    determinism_pointsmall,
    fallback_pointsmall,
    ptm_atomic_deduct,
    ptm_daily_limit,
    ptm_order_flow,
    ptm_realtime_balance,
    ptm_refund_points,
    ptm_stock_query,
    render_pointsmall,
    replay_pointsmall,
    validate_pointsmall,
)

TODAY = "2026-12-09"


def _fresh_mall(balance=100, stock=10, limit=100):
    mall = PointMall(default_daily_limit=limit)
    mall.register_user("u1", balance)
    mall.create_product("cup", "保温杯", points_cost=30, stock=stock)
    mall.create_product("empty", "缺货杯", points_cost=30, stock=0)
    return mall


# -- 缺陷 1：并发扣减必须原子，余额刚好够时只允许一单成功 -------------------

def test_concurrent_atomic_deduct_never_overdraws():
    mall = _fresh_mall(balance=100, stock=100, limit=100)
    results, errors = [], []

    def worker():
        try:
            results.append(mall.redeem("u1", "cup", today=TODAY))
        except InsufficientPointsError as exc:
            errors.append(exc)

    threads = [threading.Thread(target=worker) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    # 余额 100、单价 30：恰好 3 单成功，5 单被原子扣减拒绝
    assert len(results) == 3
    assert len(errors) == 5
    assert mall.get_balance("u1") == 10
    assert ptm_realtime_balance(mall, "u1") == 10
    assert mall.get_stock("cup") == 97
    assert mall.audit()["ok"] is True


def test_atomic_deduct_failure_has_no_side_effect():
    mall = _fresh_mall(balance=29)
    with pytest.raises(InsufficientPointsError):
        ptm_atomic_deduct(mall, "u1", 30)
    # 扣减失败不能产生流水、不能改动余额
    assert mall.get_balance("u1") == 29
    assert [e for e in mall.snapshot()["ledger"] if e["type"] == "deduct"] == []


# -- 缺陷 2：校验必须按实时余额，不接受外部传入的旧余额 ---------------------

def test_validation_uses_live_balance_not_cached_value():
    mall = _fresh_mall(balance=100, stock=100)
    order = mall.redeem("u1", "cup", quantity=2, today=TODAY)  # 扣 60，余 40
    assert order["status"] == PENDING_SHIPMENT

    # 调用方若拿缓存的旧余额 100 以为还能兑 2 件，实时校验必须拦下
    result = validate_pointsmall(mall, "u1", "cup", quantity=2, today=TODAY)
    assert result["valid"] is False
    assert result["checks"]["balance"]["live_balance"] == 40
    with pytest.raises(InsufficientPointsError):
        mall.redeem("u1", "cup", quantity=2, today=TODAY)


# -- 缺陷 3：取消订单必须退回积分，且重复取消幂等 ---------------------------

def test_cancel_refunds_points_idempotently():
    mall = _fresh_mall(balance=100)
    order = mall.redeem("u1", "cup", today=TODAY)
    assert mall.get_balance("u1") == 70

    cancelled = ptm_refund_points(mall, order["order_id"])
    assert cancelled["status"] == CANCELLED
    assert cancelled["refunded"] is True
    assert mall.get_balance("u1") == 100
    # 库存同步退回
    assert mall.get_stock("cup") == 10

    # 重复取消幂等：不再退一次积分
    again = ptm_refund_points(mall, order["order_id"])
    assert again["already_refunded"] is True
    assert mall.get_balance("u1") == 100
    assert mall.audit()["ok"] is True


def test_shipped_order_cannot_be_cancelled():
    mall = _fresh_mall()
    order = mall.redeem("u1", "cup", today=TODAY)
    ptm_order_flow(mall, order["order_id"], "ship")
    with pytest.raises(IllegalOrderTransitionError):
        ptm_order_flow(mall, order["order_id"], "cancel")
    # 没退分
    assert mall.get_balance("u1") == 70


# -- 缺陷 4：库存实时查询，零库存页面禁用且无法下单 -------------------------

def test_zero_stock_blocks_page_and_order():
    mall = _fresh_mall()
    view = ptm_stock_query(mall, "empty")
    assert view == {"product_id": "empty", "stock": 0, "can_redeem": False}

    page = render_pointsmall(mall, "empty", user_id="u1", today=TODAY)
    assert page["button"] == "disabled"
    assert page["can_redeem"] is False
    assert page["disabled_reason"] == "out_of_stock"

    with pytest.raises(OutOfStockError):
        mall.redeem("u1", "empty", today=TODAY)


def test_last_stock_then_realtime_sold_out():
    mall = _fresh_mall(stock=1, limit=100)
    mall.redeem("u1", "cup", today=TODAY)
    view = render_pointsmall(mall, "cup", user_id="u1", today=TODAY)
    assert view["stock"] == 0
    assert view["button"] == "disabled"
    with pytest.raises(OutOfStockError):
        mall.redeem("u1", "cup", today=TODAY)


# -- 缺陷 5：每日限兑按自然日实时计数，超限拦截 -----------------------------

def test_daily_limit_enforced_by_live_count():
    mall = PointMall(default_daily_limit=3)
    mall.register_user("u1", 10000)
    mall.create_product("cup", "保温杯", points_cost=10, stock=100)

    for _ in range(3):
        mall.redeem("u1", "cup", today=TODAY)

    usage = ptm_daily_limit(mall, "u1", TODAY, product_id="cup")
    assert usage["quantity"] == 3
    assert usage["remaining"] == 0
    assert usage["allowed"] is False

    with pytest.raises(DailyLimitExceededError):
        mall.redeem("u1", "cup", today=TODAY)

    # 次日额度恢复
    tomorrow = "2026-12-10"
    assert mall.redeem("u1", "cup", today=tomorrow)["status"] == PENDING_SHIPMENT


def test_cancelled_order_releases_daily_quota():
    mall = PointMall(default_daily_limit=1)
    mall.register_user("u1", 10000)
    mall.create_product("cup", "保温杯", points_cost=10, stock=100)

    order = mall.redeem("u1", "cup", today=TODAY)
    with pytest.raises(DailyLimitExceededError):
        mall.redeem("u1", "cup", today=TODAY)

    mall.cancel_order(order["order_id"])
    # 取消释放当日额度，可以再兑
    new_order = mall.redeem("u1", "cup", today=TODAY)
    assert new_order["status"] == PENDING_SHIPMENT


# -- 缺陷 6：订单按状态机合法流转 -------------------------------------------

def test_order_status_machine():
    mall = _fresh_mall()
    order = mall.redeem("u1", "cup", today=TODAY)

    shipped = ptm_order_flow(mall, order["order_id"], "ship")
    assert shipped["status"] == SHIPPED
    done = ptm_order_flow(mall, order["order_id"], "complete")
    assert done["status"] == COMPLETED

    # 终态不允许任何流转
    with pytest.raises(IllegalOrderTransitionError):
        ptm_order_flow(mall, order["order_id"], "ship")
    with pytest.raises(IllegalOrderTransitionError):
        ptm_order_flow(mall, order["order_id"], "cancel")


def test_order_flow_transition_table_exposed():
    mall = _fresh_mall()
    spec = ptm_order_flow(mall)
    assert spec["transitions"][PENDING_SHIPMENT] == ["cancel", "ship"]
    assert spec["transitions"][COMPLETED] == []


# -- 账本审计、事件重放、降级出口的整体回归 ---------------------------------

def test_audit_replay_determinism_after_mixed_flow():
    mall = PointMall(default_daily_limit=5)
    mall.register_user("u1", 500)
    mall.create_product("cup", "保温杯", points_cost=30, stock=8)

    o1 = mall.redeem("u1", "cup", quantity=2, today=TODAY)
    o2 = mall.redeem("u1", "cup", today=TODAY)
    mall.cancel_order(o1["order_id"])           # 退 60
    mall.transition(o2["order_id"], "ship")
    mall.transition(o2["order_id"], "complete")

    audit = audit_pointsmall(mall)
    assert audit["ok"] is True, audit["discrepancies"]

    replayed = replay_pointsmall(mall)
    assert replayed["matches"] is True
    assert replayed["replayed_events"] == len(mall.events)

    check = determinism_pointsmall(mall)
    assert check["deterministic"] is True


def test_fallback_wraps_domain_errors_without_crashing():
    mall = _fresh_mall(balance=10)
    wrapped = fallback_pointsmall(
        lambda: mall.redeem("u1", "cup", today=TODAY),
        operation="redeem",
    )
    assert wrapped["ok"] is False
    assert wrapped["error"] == "insufficient_points"
    assert wrapped["fallback"] == "static_degraded_page"
    assert wrapped["data"] is None
