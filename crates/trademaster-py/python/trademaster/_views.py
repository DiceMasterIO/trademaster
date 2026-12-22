"""Restricted views of an engine: each forwards only the methods of one role.

They keep code from reaching operations it has no business calling; they are not a
sandbox against hostile code. A new engine method goes into exactly one ``_methods``.
"""

from __future__ import annotations

from typing import Any


class _View:
    __slots__ = ("__engine",)
    _methods: tuple[str, ...] = ()

    def __init__(self, engine: Any) -> None:
        self.__engine = engine

    def __getattr__(self, name: str) -> Any:
        if name in type(self)._methods:
            return getattr(self.__engine, name)
        raise AttributeError(f"{type(self).__name__} has no operation {name!r}")

    def __dir__(self) -> list[str]:
        return list(type(self)._methods)


class PlayerView(_View):
    """Player operations."""

    __slots__ = ()
    _methods = (
        "spendable_balance",
        "get_item",
        "get_auction",
        "transfer_currency",
        "transfer_item",
        "prepare_transfer_item",
        "commit_prepared_transfer",
        "split_item",
        "merge_items",
        "update_metadata",
        "lock_item",
        "bind_item",
        "unlock_item",
        "open_trade",
        "add_trade_item",
        "remove_trade_item",
        "set_trade_currency",
        "confirm_trade",
        "commit_trade",
        "prepare_trade_commit",
        "commit_prepared_trade",
        "cancel_trade",
        "craft",
        "prepare_craft",
        "commit_prepared_craft",
        "create_auction",
        "place_bid",
        "buyout_auction",
        "prepare_auction_buyout",
        "commit_prepared_auction_buyout",
        "cancel_auction",
        "search_auctions",
    )


class AdminView(_View):
    """Audited admin and LiveOps operations."""

    __slots__ = ()
    _methods = (
        "verify_invariants",
        "grant_currency",
        "grant_currency_with_provider",
        "mint_item",
        "burn_item",
        "force_unlock_item",
        "set_template_rule",
        "patch_template_rule",
        "set_trading_paused",
        "set_auctions_paused",
        "set_account_quarantine",
        "set_auction_payout_hold",
        "extend_auction_payout_hold",
        "anonymize_subject",
        "rollback_tx",
        "execute_chargeback_clawback",
    )


class PgAdminView(AdminView):
    """Admin operations of ``PgEconomy``."""

    __slots__ = ()
    _methods = AdminView._methods + (
        "write_balance_checkpoints",
        "reset_market_baseline",
        "rebase_ledger_totals",
    )


class SweeperView(_View):
    """Background sweeper operations."""

    __slots__ = ()
    _methods = (
        "sweep_expired_trades",
        "sweep_expired_locks",
        "sweep_expired_auctions",
        "sweep_due_auction_payouts",
    )


class MemorySweeperView(SweeperView):
    """Sweeper operations of ``MemoryEngine``."""

    __slots__ = ()
    _methods = SweeperView._methods + ("prune_idempotency_keys",)


class PgSweeperView(SweeperView):
    """Sweeper operations of ``PgEconomy``."""

    __slots__ = ()
    _methods = SweeperView._methods + (
        "sweep_all",
        "maintain_singleton",
        "detach_expired_partitions",
        "detach_partitions",
        "list_detached_partitions",
        "export_detached_partition",
        "drop_detached_partition",
        "archive_expired_partitions",
    )


class DebugView(_View):
    """Forensic read operations."""

    __slots__ = ()
    _methods = ("debug_trade", "debug_listing", "trace_item", "debug_player")
