# -*- coding: utf-8 -*-
"""
积分商城领域模块。

针对六类线上缺陷的修复原则：

1. 积分扣减 —— 原子条件更新（锁内 compare-and-set），并发下不超扣、不透支；
2. 余额校验 —— 每次下单实时读取账户余额，绝不使用调用方传入的缓存余额；
3. 取消订单 —— 在订单状态机内原子退回积分，退款幂等（重复取消不会重复退）；
4. 库存查询 —— 每次实时读取库存，库存为 0 时页面与下单接口同时不可兑换；
5. 每日限兑 —— 按自然日实时计数（计数、判断、落库在同一把锁内），达上限拒单；
6. 订单流转 —— 显式状态机，只允许合法状态迁移，取消与退款绑定为一个原子动作。

模块同时采用事件溯源：所有状态变更先落事件再改状态，
``replay_pointsmall`` / ``determinism_pointsmall`` 可基于事件日志重建并校验状态。
"""

from __future__ import annotations

import copy
import threading
from datetime import date, datetime
from typing import Any, Callable, Dict, List, Optional

__all__ = [
    "PointMall",
    "PointMallError",
    "UserNotFoundError",
    "ProductNotFoundError",
    "OrderNotFoundError",
    "InsufficientPointsError",
    "OutOfStockError",
    "DailyLimitExceededError",
    "IllegalOrderTransitionError",
    "PENDING_SHIPMENT",
    "SHIPPED",
    "COMPLETED",
    "CANCELLED",
    "ORDER_TRANSITIONS",
    "ptm_atomic_deduct",
    "ptm_realtime_balance",
    "ptm_refund_points",
    "ptm_stock_query",
    "ptm_daily_limit",
    "ptm_order_flow",
    "load_pointsmall",
    "build_pointsmall",
    "render_pointsmall",
    "validate_pointsmall",
    "metrics_pointsmall",
    "audit_pointsmall",
    "fallback_pointsmall",
    "determinism_pointsmall",
    "replay_pointsmall",
]


# ---------------------------------------------------------------------------
# 订单状态机
# ---------------------------------------------------------------------------

PENDING_SHIPMENT = "pending_shipment"  # 待发货（兑换成功、积分已扣）
SHIPPED = "shipped"                    # 已发货
COMPLETED = "completed"                # 已完成（确认收货）
CANCELLED = "cancelled"                # 已取消（积分已退回）

ACTION_SHIP = "ship"
ACTION_COMPLETE = "complete"
ACTION_CANCEL = "cancel"

# 合法状态迁移表；不在表中的迁移一律拒绝
ORDER_TRANSITIONS: Dict[str, frozenset] = {
    PENDING_SHIPMENT: frozenset({ACTION_SHIP, ACTION_CANCEL}),
    SHIPPED: frozenset({ACTION_COMPLETE}),
    COMPLETED: frozenset(),
    CANCELLED: frozenset(),
}


# ---------------------------------------------------------------------------
# 领域异常
# ---------------------------------------------------------------------------

class PointMallError(Exception):
    """积分商城领域错误基类。"""

    code = "point_mall_error"


class UserNotFoundError(PointMallError):
    code = "user_not_found"


class ProductNotFoundError(PointMallError):
    code = "product_not_found"


class OrderNotFoundError(PointMallError):
    code = "order_not_found"


class InsufficientPointsError(PointMallError):
    """实时余额不足以完成扣减。"""

    code = "insufficient_points"


class OutOfStockError(PointMallError):
    """实时库存不足。"""

    code = "out_of_stock"


class DailyLimitExceededError(PointMallError):
    """当日兑换次数达到上限。"""

    code = "daily_limit_exceeded"


class IllegalOrderTransitionError(PointMallError):
    """订单状态迁移不合法。"""

    code = "illegal_order_transition"


# ---------------------------------------------------------------------------
# 核心聚合：积分商城（内存存储，线程安全，事件溯源）
# ---------------------------------------------------------------------------

class PointMall:
    """线程安全的积分商城聚合根。

    所有读写都经过同一把可重入锁；兑换事务（限兑计数 -> 库存扣减 ->
    积分扣减 -> 订单落库）在一次加锁内完成，等价于数据库的串行化事务。
    """

    def __init__(self, default_daily_limit: int = 3):
        self._lock = threading.RLock()
        self._default_daily_limit = int(default_daily_limit)
        self._users: Dict[str, int] = {}
        self._products: Dict[str, dict] = {}
        self._orders: Dict[str, dict] = {}
        self._ledger: List[dict] = []
        self._events: List[dict] = []
        self._order_seq = 0
        self._ledger_seq = 0
        # 首个事件固化商城配置，保证事件重放能还原 default_daily_limit
        self._emit({
            "kind": "mall.opened",
            "at": datetime.now().isoformat(timespec="seconds"),
            "default_daily_limit": self._default_daily_limit,
        })

    # -- 事件应用 ----------------------------------------------------------

    def _apply(self, event: dict) -> None:
        """把单个事件应用到内存状态（纯状态变更，不重复记录事件）。"""
        kind = event["kind"]

        if kind == "mall.opened":
            self._default_daily_limit = event["default_daily_limit"]
            return

        if kind == "user.registered":
            self._users[event["user_id"]] = event["balance"]
            self._append_ledger(
                user_id=event["user_id"],
                order_id=None,
                ledger_type="recharge",
                amount=event["balance"],
                balance_after=event["balance"],
                at=event["at"],
            )
            return

        if kind == "product.created":
            self._products[event["product_id"]] = {
                "product_id": event["product_id"],
                "name": event["name"],
                "points_cost": event["points_cost"],
                "stock": event["stock"],
                "initial_stock": event["stock"],
                "daily_limit": event["daily_limit"],
            }
            return

        if kind == "points.deducted":
            self._users[event["user_id"]] = event["balance_after"]
            self._append_ledger(
                user_id=event["user_id"],
                order_id=event.get("order_id"),
                ledger_type="deduct",
                amount=event["amount"],
                balance_after=event["balance_after"],
                at=event["at"],
            )
            return

        if kind == "order.redeemed":
            product = self._products[event["product_id"]]
            product["stock"] -= event["quantity"]
            self._users[event["user_id"]] = event["balance_after"]
            self._append_ledger(
                user_id=event["user_id"],
                order_id=event["order_id"],
                ledger_type="deduct",
                amount=event["total_points"],
                balance_after=event["balance_after"],
                at=event["created_at"],
            )
            self._order_seq += 1
            self._orders[event["order_id"]] = {
                "order_id": event["order_id"],
                "user_id": event["user_id"],
                "product_id": event["product_id"],
                "quantity": event["quantity"],
                "unit_points": event["unit_points"],
                "total_points": event["total_points"],
                "status": PENDING_SHIPMENT,
                "refunded": False,
                "refund_ledger_id": None,
                "created_at": event["created_at"],
                "updated_at": event["created_at"],
            }
            return

        if kind in ("order.shipped", "order.completed"):
            new_status = SHIPPED if kind == "order.shipped" else COMPLETED
            order = self._orders[event["order_id"]]
            order["status"] = new_status
            order["updated_at"] = event["at"]
            return

        if kind == "order.cancelled":
            order = self._orders[event["order_id"]]
            # 库存退回
            self._products[order["product_id"]]["stock"] += order["quantity"]
            # 积分退回
            self._users[order["user_id"]] = event["balance_after"]
            ledger_id = self._append_ledger(
                user_id=order["user_id"],
                order_id=order["order_id"],
                ledger_type="refund",
                amount=order["total_points"],
                balance_after=event["balance_after"],
                at=event["at"],
            )
            order["status"] = CANCELLED
            order["refunded"] = True
            order["refund_ledger_id"] = ledger_id
            order["updated_at"] = event["at"]
            return

        raise ValueError(f"unknown event kind: {kind}")

    def _emit(self, event: dict) -> None:
        # 调用方必须持有 self._lock
        self._apply(event)
        self._events.append(copy.deepcopy(event))

    def _append_ledger(self, user_id, order_id, ledger_type,
                       amount, balance_after, at) -> str:
        self._ledger_seq += 1
        ledger_id = f"LED-{self._ledger_seq:06d}"
        self._ledger.append({
            "ledger_id": ledger_id,
            "at": at,
            "user_id": user_id,
            "order_id": order_id,
            "type": ledger_type,
            "amount": amount,
            "balance_after": balance_after,
        })
        return ledger_id

    # -- 快照与重放 --------------------------------------------------------

    def snapshot(self) -> dict:
        """返回可 JSON 化的完整状态快照（深拷贝，外部修改不影响商城）。"""
        with self._lock:
            return {
                "default_daily_limit": self._default_daily_limit,
                "users": copy.deepcopy(self._users),
                "products": copy.deepcopy(self._products),
                "orders": copy.deepcopy(self._orders),
                "ledger": copy.deepcopy(self._ledger),
                "events": copy.deepcopy(self._events),
                "order_seq": self._order_seq,
                "ledger_seq": self._ledger_seq,
            }

    @classmethod
    def from_state(cls, state: dict) -> "PointMall":
        """从 snapshot() 的结果完整还原商城。"""
        mall = cls.__new__(cls)
        mall._lock = threading.RLock()
        mall._default_daily_limit = state["default_daily_limit"]
        mall._users = copy.deepcopy(state["users"])
        mall._products = copy.deepcopy(state["products"])
        mall._orders = copy.deepcopy(state["orders"])
        mall._ledger = copy.deepcopy(state["ledger"])
        mall._events = copy.deepcopy(state["events"])
        mall._order_seq = state["order_seq"]
        mall._ledger_seq = state["ledger_seq"]
        return mall

    @classmethod
    def from_events(cls, events: List[dict]) -> "PointMall":
        """从事件日志重放重建商城。"""
        mall = cls.__new__(cls)
        mall._lock = threading.RLock()
        mall._default_daily_limit = 3
        mall._users = {}
        mall._products = {}
        mall._orders = {}
        mall._ledger = []
        mall._events = []
        mall._order_seq = 0
        mall._ledger_seq = 0
        for event in events:
            mall._apply(copy.deepcopy(event))
        mall._events = copy.deepcopy(list(events))
        return mall

    @property
    def events(self) -> List[dict]:
        with self._lock:
            return copy.deepcopy(self._events)

    # -- 基础资料 ----------------------------------------------------------

    def register_user(self, user_id: str, balance: int) -> dict:
        if balance < 0:
            raise ValueError("初始积分不能为负")
        with self._lock:
            if user_id in self._users:
                raise ValueError(f"用户已存在: {user_id}")
            event = {
                "kind": "user.registered",
                "at": datetime.now().isoformat(timespec="seconds"),
                "user_id": user_id,
                "balance": int(balance),
            }
            self._emit(event)
            return {"user_id": user_id, "balance": int(balance)}

    def create_product(self, product_id: str, name: str,
                       points_cost: int, stock: int,
                       daily_limit: Optional[int] = None) -> dict:
        if points_cost <= 0:
            raise ValueError("兑换积分必须为正数")
        if stock < 0:
            raise ValueError("库存不能为负")
        with self._lock:
            if product_id in self._products:
                raise ValueError(f"商品已存在: {product_id}")
            event = {
                "kind": "product.created",
                "product_id": product_id,
                "name": name,
                "points_cost": int(points_cost),
                "stock": int(stock),
                "daily_limit": None if daily_limit is None else int(daily_limit),
            }
            self._emit(event)
            return copy.deepcopy(self._products[product_id])

    def _require_user(self, user_id: str) -> int:
        if user_id not in self._users:
            raise UserNotFoundError(f"用户不存在: {user_id}")
        return self._users[user_id]

    def _require_product(self, product_id: str) -> dict:
        product = self._products.get(product_id)
        if product is None:
            raise ProductNotFoundError(f"商品不存在: {product_id}")
        return product

    def _require_order(self, order_id: str) -> dict:
        order = self._orders.get(order_id)
        if order is None:
            raise OrderNotFoundError(f"订单不存在: {order_id}")
        return order

    # -- 修复点 1：原子扣减 ------------------------------------------------

    def atomic_deduct(self, user_id: str, amount: int,
                      order_id: Optional[str] = None) -> dict:
        """原子积分扣减。

        锁内 compare-and-set：先读实时余额，余额不足直接抛
        ``InsufficientPointsError`` 且不产生任何副作用；足够则扣减并
        记录流水。并发调用由同一把锁串行化，不可能超扣。
        """
        if amount <= 0:
            raise ValueError("扣减积分必须为正数")
        with self._lock:
            current = self._require_user(user_id)  # 实时余额，拒绝缓存值
            if current < amount:
                raise InsufficientPointsError(
                    f"积分不足: 当前余额 {current}，需要 {amount}"
                )
            balance_after = current - amount
            event = {
                "kind": "points.deducted",
                "at": datetime.now().isoformat(timespec="seconds"),
                "user_id": user_id,
                "order_id": order_id,
                "amount": int(amount),
                "balance_after": balance_after,
            }
            self._emit(event)
            return copy.deepcopy(self._ledger[-1])

    # -- 修复点 2：实时余额 ------------------------------------------------

    def get_balance(self, user_id: str) -> int:
        """实时读取账户余额；任何校验都必须以此方法的返回为准。"""
        with self._lock:
            return self._require_user(user_id)

    # -- 修复点 4：实时库存 ------------------------------------------------

    def get_stock(self, product_id: str) -> int:
        """实时读取可兑换库存。"""
        with self._lock:
            return self._require_product(product_id)["stock"]

    # -- 修复点 5：每日限兑计数 --------------------------------------------

    @staticmethod
    def _norm_today(today: Any) -> str:
        if today is None:
            return date.today().isoformat()
        if isinstance(today, date):
            return today.isoformat()
        return str(today)

    def daily_usage(self, user_id: str, today: Any = None) -> dict:
        """实时统计某用户自然日内已占用的兑换额度。

        已取消订单释放额度（取消后库存与积分均退回），因此只统计
        非取消状态的订单；统计与下单在同一把锁内，不存在读到旧计数的窗口。
        """
        today_iso = self._norm_today(today)
        with self._lock:
            self._require_user(user_id)
            count = 0
            quantity = 0
            for order in self._orders.values():
                if (order["user_id"] == user_id
                        and order["created_at"][:10] == today_iso
                        and order["status"] != CANCELLED):
                    count += 1
                    quantity += order["quantity"]
            return {
                "user_id": user_id,
                "date": today_iso,
                "order_count": count,
                "quantity": quantity,
            }

    def _active_limit_for(self, product: dict) -> int:
        return product["daily_limit"] or self._default_daily_limit

    # -- 兑换主事务 --------------------------------------------------------

    def redeem(self, user_id: str, product_id: str,
               quantity: int = 1, today: Any = None) -> dict:
        """兑换商品：一个串行化事务完成全部校验与扣减。

        顺序（全部在同一把锁内）：
        每日限兑实时计数 -> 实时库存校验/扣减 -> 实时余额原子扣减 -> 订单落库。
        任一步失败都不产生副作用（库存、积分不会出现扣了一半的状态）。
        """
        if quantity <= 0:
            raise ValueError("兑换数量必须为正数")
        today_iso = self._norm_today(today)
        with self._lock:
            self._require_user(user_id)
            product = self._require_product(product_id)

            # 1) 每日限兑：实时计数
            limit = self._active_limit_for(product)
            used = self.daily_usage(user_id, today_iso)["quantity"]
            if used + quantity > limit:
                raise DailyLimitExceededError(
                    f"超出每日限兑: 今日已兑 {used} 件，上限 {limit} 件，"
                    f"本次申请 {quantity} 件"
                )

            # 2) 实时库存：条件判断，杜绝零库存仍可下单
            if product["stock"] < quantity:
                raise OutOfStockError(
                    f"库存不足: 商品 {product_id} 实时库存 {product['stock']}，"
                    f"需要 {quantity}"
                )

            total_points = product["points_cost"] * quantity

            # 3) 实时余额原子扣减（compare-and-set，不足则整体失败）
            balance = self._users[user_id]
            if balance < total_points:
                raise InsufficientPointsError(
                    f"积分不足: 实时余额 {balance}，需要 {total_points}"
                )
            balance_after = balance - total_points

            # 4) 单一事件原子完成库存扣减 + 积分扣减 + 订单落库
            #    序号仅在 _apply 内递增一次，保证实时路径与事件重放路径一致
            order_id = f"ORD-{self._order_seq + 1:06d}"
            event = {
                "kind": "order.redeemed",
                "order_id": order_id,
                "user_id": user_id,
                "product_id": product_id,
                "quantity": int(quantity),
                "unit_points": product["points_cost"],
                "total_points": total_points,
                "balance_after": balance_after,
                "created_at": datetime.now().isoformat(timespec="seconds"),
            }
            self._emit(event)
            return copy.deepcopy(self._orders[order_id])

    # -- 修复点 3：取消退回（幂等） ----------------------------------------

    def cancel_order(self, order_id: str) -> dict:
        """取消待发货订单并退回积分；重复取消幂等，不重复退款。"""
        with self._lock:
            order = self._require_order(order_id)

            # 幂等保护：已取消订单直接返回，不再退一次积分
            if order["status"] == CANCELLED:
                result = copy.deepcopy(order)
                result["already_refunded"] = True
                return result

            if ACTION_CANCEL not in ORDER_TRANSITIONS[order["status"]]:
                raise IllegalOrderTransitionError(
                    f"订单状态 {order['status']} 不允许取消，"
                    f"仅 {PENDING_SHIPMENT} 状态可取消"
                )

            balance_after = self._users[order["user_id"]] + order["total_points"]
            self._emit({
                "kind": "order.cancelled",
                "order_id": order_id,
                "at": datetime.now().isoformat(timespec="seconds"),
                "balance_after": balance_after,
            })
            result = copy.deepcopy(self._orders[order_id])
            result["already_refunded"] = False
            return result

    # -- 修复点 6：订单状态流转 --------------------------------------------

    def transition(self, order_id: str, action: str) -> dict:
        """按状态机驱动订单流转，非法迁移抛 ``IllegalOrderTransitionError``。"""
        with self._lock:
            order = self._require_order(order_id)
            allowed = ORDER_TRANSITIONS.get(order["status"], frozenset())
            if action not in allowed:
                raise IllegalOrderTransitionError(
                    f"非法订单流转: {order['status']} --{action}--> ?，"
                    f"当前状态允许的动作: {sorted(allowed) or '无'}"
                )
            if action == ACTION_CANCEL:
                return self.cancel_order(order_id)

            kind = "order.shipped" if action == ACTION_SHIP else "order.completed"
            self._emit({
                "kind": kind,
                "order_id": order_id,
                "at": datetime.now().isoformat(timespec="seconds"),
            })
            return copy.deepcopy(self._orders[order_id])

    def get_order(self, order_id: str) -> dict:
        with self._lock:
            return copy.deepcopy(self._require_order(order_id))

    # -- 实时校验（不落库） ------------------------------------------------

    def validate_redeem(self, user_id: str, product_id: str,
                        quantity: int = 1, today: Any = None) -> dict:
        """下单前校验，全部基于实时状态，不修改任何数据。"""
        today_iso = self._norm_today(today)
        errors: List[dict] = []
        checks: Dict[str, dict] = {}

        with self._lock:
            if quantity <= 0:
                errors.append({"code": "invalid_quantity",
                               "message": "兑换数量必须为正数"})

            if user_id not in self._users:
                errors.append({"code": UserNotFoundError.code,
                               "message": f"用户不存在: {user_id}"})
            if product_id not in self._products:
                errors.append({"code": ProductNotFoundError.code,
                               "message": f"商品不存在: {product_id}"})

            if not errors and quantity > 0:
                balance = self._users[user_id]          # 实时余额
                product = self._products[product_id]
                total_points = product["points_cost"] * quantity

                checks["balance"] = {
                    "live_balance": balance,            # 明确标注实时值
                    "need": total_points,
                    "ok": balance >= total_points,
                }
                if balance < total_points:
                    errors.append({
                        "code": InsufficientPointsError.code,
                        "message": f"积分不足: 实时余额 {balance}，需要 {total_points}",
                    })

                checks["stock"] = {
                    "live_stock": product["stock"],     # 实时库存
                    "need": quantity,
                    "ok": product["stock"] >= quantity,
                }
                if product["stock"] < quantity:
                    errors.append({
                        "code": OutOfStockError.code,
                        "message": f"库存不足: 实时库存 {product['stock']}，需要 {quantity}",
                    })

                limit = self._active_limit_for(product)
                used = self.daily_usage(user_id, today_iso)["quantity"]
                checks["daily_limit"] = {
                    "date": today_iso,
                    "used": used,
                    "limit": limit,
                    "remaining": max(0, limit - used),
                    "ok": used + quantity <= limit,
                }
                if used + quantity > limit:
                    errors.append({
                        "code": DailyLimitExceededError.code,
                        "message": f"超出每日限兑: 已用 {used}/{limit}",
                    })

            return {"valid": not errors, "errors": errors, "checks": checks}

    # -- 页面渲染（实时库存驱动按钮状态） ----------------------------------

    def render_product(self, product_id: str,
                       user_id: Optional[str] = None,
                       today: Any = None) -> dict:
        """渲染商品兑换页：库存为 0 时按钮禁用，杜绝页面仍可兑换。"""
        with self._lock:
            product = self._require_product(product_id)
            view = {
                "product_id": product["product_id"],
                "name": product["name"],
                "points_cost": product["points_cost"],
                "stock": product["stock"],                    # 实时库存
                "can_redeem": product["stock"] > 0,
                "button": "enabled" if product["stock"] > 0 else "disabled",
                "disabled_reason": None if product["stock"] > 0 else "out_of_stock",
            }
            if user_id is not None:
                if user_id not in self._users:
                    raise UserNotFoundError(f"用户不存在: {user_id}")
                balance = self._users[user_id]
                limit = self._active_limit_for(product)
                used = self.daily_usage(user_id, today)["quantity"]
                view.update({
                    "user_id": user_id,
                    "live_balance": balance,
                    "affordable": balance >= product["points_cost"],
                    "daily_used": used,
                    "daily_limit": limit,
                    "daily_remaining": max(0, limit - used),
                })
            return view

    def render_catalog(self, user_id: Optional[str] = None,
                       today: Any = None) -> List[dict]:
        with self._lock:
            return [
                self.render_product(pid, user_id=user_id, today=today)
                for pid in self._products
            ]

    # -- 监控指标与一致性审计 ----------------------------------------------

    def metrics(self) -> dict:
        with self._lock:
            status_count: Dict[str, int] = {}
            for order in self._orders.values():
                status_count[order["status"]] = \
                    status_count.get(order["status"], 0) + 1

            points_deducted = sum(
                e["amount"] for e in self._ledger if e["type"] == "deduct")
            points_refunded = sum(
                e["amount"] for e in self._ledger if e["type"] == "refund")
            points_recharged = sum(
                e["amount"] for e in self._ledger if e["type"] == "recharge")

            return {
                "users": len(self._users),
                "products": len(self._products),
                "orders_total": len(self._orders),
                "orders_by_status": status_count,
                "points_recharged": points_recharged,
                "points_deducted": points_deducted,
                "points_refunded": points_refunded,
                "points_outstanding": points_deducted - points_refunded,
                "ledger_entries": len(self._ledger),
                "events": len(self._events),
            }

    def audit(self) -> dict:
        """审计账本一致性，返回所有不平的账。"""
        discrepancies: List[dict] = []
        with self._lock:
            # 1) 每个用户：充值 - 扣减 + 退回 == 当前实时余额
            for user_id, balance in self._users.items():
                signed = 0
                for entry in self._ledger:
                    if entry["user_id"] != user_id:
                        continue
                    if entry["type"] in ("recharge", "refund"):
                        signed += entry["amount"]
                    else:
                        signed -= entry["amount"]
                if signed != balance:
                    discrepancies.append({
                        "type": "balance_mismatch",
                        "user_id": user_id,
                        "ledger_balance": signed,
                        "actual_balance": balance,
                    })

            # 2) 每个商品：当前库存 + 未取消订单占用 == 初始库存
            for product_id, product in self._products.items():
                occupied = sum(
                    o["quantity"] for o in self._orders.values()
                    if o["product_id"] == product_id
                    and o["status"] != CANCELLED
                )
                if product["stock"] + occupied != product["initial_stock"]:
                    discrepancies.append({
                        "type": "stock_mismatch",
                        "product_id": product_id,
                        "initial_stock": product["initial_stock"],
                        "live_stock": product["stock"],
                        "occupied": occupied,
                    })

            # 3) 订单与流水一一对应：未取消必有扣减，已取消必有且仅有一次退回
            for order_id, order in self._orders.items():
                deducts = [e for e in self._ledger
                           if e["order_id"] == order_id and e["type"] == "deduct"]
                refunds = [e for e in self._ledger
                           if e["order_id"] == order_id and e["type"] == "refund"]
                if len(deducts) != 1:
                    discrepancies.append({
                        "type": "ledger_mismatch",
                        "order_id": order_id,
                        "message": f"扣减流水数量={len(deducts)}，应为 1",
                    })
                if order["status"] == CANCELLED:
                    if len(refunds) != 1:
                        discrepancies.append({
                            "type": "ledger_mismatch",
                            "order_id": order_id,
                            "message": f"退款流水数量={len(refunds)}，应为 1",
                        })
                    if not order["refunded"]:
                        discrepancies.append({
                            "type": "refund_flag_mismatch",
                            "order_id": order_id,
                        })
                elif refunds:
                    discrepancies.append({
                        "type": "unexpected_refund",
                        "order_id": order_id,
                    })

            return {
                "ok": not discrepancies,
                "checked_users": len(self._users),
                "checked_products": len(self._products),
                "checked_orders": len(self._orders),
                "discrepancies": discrepancies,
            }


# ---------------------------------------------------------------------------
# 演示商城（种子确定，便于复现与测试）
# ---------------------------------------------------------------------------

_DEMO_LOCK = threading.Lock()
_DEMO_MALLS: Dict[int, PointMall] = {}


def _build_demo_mall(seed: int) -> PointMall:
    mall = PointMall(default_daily_limit=3)
    mall.register_user("U1001", 100 + seed)
    mall.register_user("U1002", 50)
    mall.create_product("P-CUP", "保温杯", points_cost=30,
                        stock=2 + seed % 3)
    mall.create_product("P-PEN", "签字笔", points_cost=10, stock=0)
    mall.create_product("P-BAG", "帆布袋", points_cost=60,
                        stock=5, daily_limit=2)
    return mall


def get_demo_mall(seed: int = 1) -> PointMall:
    """按种子获取共享演示商城（同种子返回同一实例）。"""
    with _DEMO_LOCK:
        mall = _DEMO_MALLS.get(seed)
        if mall is None:
            mall = _build_demo_mall(seed)
            _DEMO_MALLS[seed] = mall
        return mall


def _coerce_mall(obj: Any) -> PointMall:
    """把多种入参统一成 PointMall：实例直用、int 取演示商城、dict 还原快照。"""
    if isinstance(obj, PointMall):
        return obj
    if isinstance(obj, bool):
        raise TypeError("布尔值不是合法的商城标识")
    if isinstance(obj, int):
        return get_demo_mall(obj)
    if isinstance(obj, dict):
        return PointMall.from_state(obj)
    raise TypeError(f"无法识别的商城入参类型: {type(obj).__name__}")


# ---------------------------------------------------------------------------
# 15 个对外函数（题目契约：第一个位置参数传 int 种子时也必须返回非 None）
# ---------------------------------------------------------------------------

def ptm_atomic_deduct(mall: Any, user_id: Optional[str] = None,
                      amount: int = 0,
                      order_id: Optional[str] = None) -> Any:
    """修复点 1：原子扣减。

    传入完整参数时执行锁内 compare-and-set 扣减；只传商城时返回该原子
    操作的能力描述与实时余额视图（不落库）。
    """
    m = _coerce_mall(mall)
    if user_id is None:
        with m._lock:
            return {
                "operation": "ptm_atomic_deduct",
                "guarantee": "compare_and_set_under_lock",
                "live_balances": dict(m._users),
                "ledger_entries": len(m._ledger),
            }
    return m.atomic_deduct(user_id, amount, order_id=order_id)


def ptm_realtime_balance(mall: Any,
                         user_id: Optional[str] = None) -> Any:
    """修复点 2：实时余额。始终读当前账户，不接受任何缓存余额入参。"""
    m = _coerce_mall(mall)
    if user_id is None:
        with m._lock:
            return {
                "operation": "ptm_realtime_balance",
                "source": "live_store",
                "live_balances": dict(m._users),
            }
    return m.get_balance(user_id)


def ptm_refund_points(mall: Any, order_id: Optional[str] = None,
                      user_id: Optional[str] = None) -> Any:
    """修复点 3：取消订单退回积分，退款幂等。"""
    m = _coerce_mall(mall)
    if order_id is None:
        return {
            "operation": "ptm_refund_points",
            "cancellable_status": PENDING_SHIPMENT,
            "idempotent": True,
            "rule": "仅待发货订单可取消；重复取消不重复退回积分",
        }
    return m.cancel_order(order_id)


def ptm_stock_query(mall: Any, product_id: Optional[str] = None) -> Any:
    """修复点 4：实时库存查询；库存为 0 时明确标记不可兑换。"""
    m = _coerce_mall(mall)
    if product_id is None:
        with m._lock:
            return {
                "operation": "ptm_stock_query",
                "source": "live_store",
                "stocks": {pid: p["stock"] for pid, p in m._products.items()},
            }
    stock = m.get_stock(product_id)
    return {
        "product_id": product_id,
        "stock": stock,
        "can_redeem": stock > 0,
    }


def ptm_daily_limit(mall: Any, user_id: Optional[str] = None,
                    today: Any = None,
                    product_id: Optional[str] = None) -> Any:
    """修复点 5：每日限兑实时计数与判定。"""
    m = _coerce_mall(mall)
    if user_id is None:
        with m._lock:
            return {
                "operation": "ptm_daily_limit",
                "default_daily_limit": m._default_daily_limit,
                "product_limits": {
                    pid: p["daily_limit"] for pid, p in m._products.items()
                },
            }
    usage = m.daily_usage(user_id, today)
    limit = m._default_daily_limit
    if product_id is not None:
        limit = m._active_limit_for(m._require_product(product_id))
    usage["limit"] = limit
    usage["remaining"] = max(0, limit - usage["quantity"])
    usage["allowed"] = usage["quantity"] < limit
    return usage


def ptm_order_flow(mall: Any, order_id: Optional[str] = None,
                   action: Optional[str] = None) -> Any:
    """修复点 6：订单按状态机流转；无动作入参时返回状态迁移表。"""
    m = _coerce_mall(mall)
    if order_id is None or action is None:
        return {
            "operation": "ptm_order_flow",
            "states": [PENDING_SHIPMENT, SHIPPED, COMPLETED, CANCELLED],
            "transitions": {
                state: sorted(actions)
                for state, actions in ORDER_TRANSITIONS.items()
            },
        }
    return m.transition(order_id, action)


def load_pointsmall(source: Any) -> PointMall:
    """加载商城：int 取确定性演示商城，dict 为快照还原，list 为事件重放。"""
    if isinstance(source, PointMall):
        return source
    if isinstance(source, bool):
        raise TypeError("布尔值不是合法的加载源")
    if isinstance(source, int):
        return get_demo_mall(source)
    if isinstance(source, list):
        return PointMall.from_events(source)
    if isinstance(source, dict):
        return PointMall.from_state(source)
    raise TypeError(f"无法识别的加载源: {type(source).__name__}")


def build_pointsmall(spec: Any) -> Any:
    """构造并校验商品/兑换规格，返回规范化结果（不依赖商城实例）。"""
    if isinstance(spec, int):
        # 仅给种子：返回演示商品目录的规范化构造结果
        mall = get_demo_mall(spec)
        with mall._lock:
            return [copy.deepcopy(p) for p in mall._products.values()]

    if not isinstance(spec, dict):
        raise TypeError("spec 必须是 dict")

    normalized = {
        "product_id": str(spec["product_id"]),
        "name": str(spec.get("name", spec["product_id"])),
        "points_cost": int(spec["points_cost"]),
        "stock": int(spec.get("stock", 0)),
        "daily_limit": (None if spec.get("daily_limit") is None
                        else int(spec["daily_limit"])),
    }
    if normalized["points_cost"] <= 0:
        raise ValueError("points_cost 必须为正数")
    if normalized["stock"] < 0:
        raise ValueError("stock 不能为负")
    if normalized["daily_limit"] is not None and normalized["daily_limit"] <= 0:
        raise ValueError("daily_limit 必须为正数")
    return normalized


def render_pointsmall(mall: Any, product_id: Optional[str] = None,
                      user_id: Optional[str] = None,
                      today: Any = None) -> Any:
    """渲染兑换页面：库存实时驱动按钮，零库存商品禁用兑换。"""
    m = _coerce_mall(mall)
    if product_id is None:
        return {
            "page": "points_mall_catalog",
            "products": m.render_catalog(user_id=user_id, today=today),
        }
    return m.render_product(product_id, user_id=user_id, today=today)


def validate_pointsmall(mall: Any, user_id: Optional[str] = None,
                        product_id: Optional[str] = None,
                        quantity: int = 1, today: Any = None) -> dict:
    """基于实时余额/实时库存/当日计数做下单前校验，不落库。"""
    m = _coerce_mall(mall)
    if user_id is None or product_id is None:
        return {
            "valid": False,
            "errors": [{
                "code": "missing_argument",
                "message": "user_id 与 product_id 为必填项",
            }],
            "checks": {},
        }
    return m.validate_redeem(user_id, product_id, quantity=quantity, today=today)


def metrics_pointsmall(mall: Any) -> dict:
    """返回商城运行指标（订单状态分布、积分扣减/退回总量等）。"""
    return _coerce_mall(mall).metrics()


def audit_pointsmall(mall: Any) -> dict:
    """审计余额、库存、订单流水三方一致性。"""
    return _coerce_mall(mall).audit()


_RETRIABLE_CODES = frozenset({
    DailyLimitExceededError.code,   # 次日额度恢复，可重试
    PointMallError.code,
})


def fallback_pointsmall(context: Any, operation: Optional[str] = None) -> dict:
    """统一降级出口：把领域异常/失败上下文包装成安全响应，不让页面崩溃。

    也支持直接传可调用对象：执行成功返回 ``ok=True``，抛异常则自动降级。
    """
    if callable(context):
        try:
            return {"ok": True, "operation": operation, "fallback": False,
                    "error": None, "data": context()}
        except Exception as exc:  # noqa: BLE001 - 降级入口本就需要兜底
            context = exc

    if isinstance(context, BaseException):
        code = getattr(context, "code", type(context).__name__)
        message = str(context)
    elif isinstance(context, dict):
        code = context.get("code", "unknown_error")
        message = context.get("message", str(context))
    else:
        code = "unknown_error"
        message = str(context)

    return {
        "ok": False,
        "operation": operation,
        "error": code,
        "message": message,
        "retriable": code in _RETRIABLE_CODES,
        "fallback": "static_degraded_page",
        "data": None,
    }


def replay_pointsmall(source: Any) -> dict:
    """基于事件日志重放商城，并与当前实时状态快照比对。"""
    mall = _coerce_mall(source)
    events = mall.events
    rebuilt = PointMall.from_events(events)
    live_snapshot = mall.snapshot()
    rebuilt_snapshot = rebuilt.snapshot()
    return {
        "replayed_events": len(events),
        "matches": rebuilt_snapshot == live_snapshot,
        "snapshot": rebuilt_snapshot,
    }


def determinism_pointsmall(seed: Any = 1) -> dict:
    """确定性校验：同一事件序列重放两次，状态必须与线上状态完全一致。"""
    if isinstance(seed, PointMall):
        mall = seed
    elif isinstance(seed, int):
        mall = get_demo_mall(seed)
    elif isinstance(seed, dict):
        mall = PointMall.from_state(seed)
    else:
        raise TypeError("seed 必须是 int / PointMall / 快照 dict")

    events = mall.events
    replay_a = PointMall.from_events(events).snapshot()
    replay_b = PointMall.from_events(events).snapshot()
    live = mall.snapshot()
    return {
        "deterministic": replay_a == replay_b == live,
        "event_count": len(events),
        "snapshot": replay_a,
    }
