"""Comprehensive adversarial pytest verification suite for fixtures/banking_fixtures.py."""

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest


def _load_sut() -> ModuleType:
    """Dynamically resolve the banking SUT module on every call."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut_dynamic", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Unable to load mutant module from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    repo_root = str(Path(__file__).resolve().parents[3])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    return importlib.import_module("fixtures.banking_fixtures")


def _assert_int_cents(*values: object) -> None:
    """Verify all monetary values are strict integers (never bool or float)."""
    for value in values:
        assert type(value) is int


# ---------------------------------------------------------------------------
# 1. Negative & Rejection Tests (Adversarial First)
# ---------------------------------------------------------------------------


def test_account_transfer_rejects_zero_amount() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 2000)

    result = src.transfer(0, dst)

    assert result is False
    assert src.balance == 5000
    assert dst.balance == 2000
    assert src.audit_records == []
    assert dst.audit_records == []
    assert src.balance + dst.balance == 7000
    _assert_int_cents(src.balance, dst.balance)


def test_account_transfer_rejects_negative_amount() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 2000)

    result = src.transfer(-1, dst)

    assert result is False
    assert src.balance == 5000
    assert dst.balance == 2000
    assert src.audit_records == []
    assert dst.audit_records == []
    assert src.balance + dst.balance == 7000
    _assert_int_cents(src.balance, dst.balance)


def test_module_transfer_rejects_invalid_and_overdraft() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 1000)
    dst = sut.Account("bob", 500)

    res_zero = sut.transfer(src, dst, 0)
    res_neg = sut.transfer(src, dst, -500)
    res_over = sut.transfer(src, dst, 1001)

    assert res_zero is False
    assert res_neg is False
    assert res_over is False
    assert src.balance == 1000
    assert dst.balance == 500
    assert src.audit_records == []
    assert dst.audit_records == []
    assert src.balance + dst.balance == 1500
    _assert_int_cents(src.balance, dst.balance)


def test_account_transfer_rejects_overdraft_without_fee() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 500)
    dst = sut.Account("bob", 300)

    result = src.transfer(501, dst)

    assert result is False
    assert src.balance == 500
    assert dst.balance == 300
    assert src.audit_records == []
    assert dst.audit_records == []
    assert src.balance + dst.balance == 800
    _assert_int_cents(src.balance, dst.balance)


def test_account_transfer_rejects_overdraft_triggered_by_fee_boundary() -> None:
    sut = _load_sut()
    # 1001 cents incurs a 100-cent fee -> total 1101 > balance 1100
    src = sut.Account("alice", 1100)
    dst = sut.Account("bob", 400)

    result = src.transfer(1001, dst)

    assert result is False
    assert src.balance == 1100
    assert dst.balance == 400
    assert src.audit_records == []
    assert dst.audit_records == []
    assert src.balance + dst.balance == 1500
    _assert_int_cents(src.balance, dst.balance)


@pytest.mark.parametrize("bad_key", ["", None, 123, 0, False, ["k"]])
def test_settlement_initiate_rejects_malformed_idempotency_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.initiate("tx-bad-key", src, dst, 500, bad_key)  # type: ignore[arg-type]

    assert svc.transactions == {}
    assert svc.processed_keys == set()
    assert svc.get_state("tx-bad-key") is None
    assert src.balance == 5000
    assert dst.balance == 1000
    assert src.balance + dst.balance == 6000
    assert src.audit_records == []
    assert dst.audit_records == []


def test_settlement_initiate_rejects_duplicate_tx_id_and_non_positive_amounts() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    assert svc.initiate("tx-zero", src, dst, 0, "key-zero") is False
    assert svc.get_state("tx-zero") is None
    assert svc.transactions == {}

    assert svc.initiate("tx-neg", src, dst, -100, "key-neg") is False
    assert svc.get_state("tx-neg") is None
    assert svc.transactions == {}

    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True
    assert svc.initiate("tx-1", src, dst, 900, "key-other") is False
    assert svc.get_state("tx-1") == "PENDING"
    assert svc.transactions["tx-1"]["amount"] == 500
    assert svc.transactions["tx-1"]["idempotency_key"] == "key-1"
    assert src.balance + dst.balance == 6000
    assert src.audit_records == []
    assert dst.audit_records == []


@pytest.mark.parametrize("bad_key", ["", None, 42, True])
def test_settlement_begin_processing_rejects_malformed_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.begin_processing("tx-1", bad_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "PENDING"
    assert src.balance == 5000
    assert dst.balance == 1000
    assert src.balance + dst.balance == 6000
    assert src.audit_records == []


def test_settlement_begin_processing_rejects_missing_wrong_state_and_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    assert svc.begin_processing("missing-tx", "key-1") is False
    assert svc.get_state("missing-tx") is None

    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        svc.begin_processing("tx-1", "wrong-key")
    assert svc.get_state("tx-1") == "PENDING"

    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.get_state("tx-1") == "PROCESSING"

    # Already PROCESSING -> must return False without state mutation
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"
    assert src.balance + dst.balance == 6000
    assert src.audit_records == []
    assert dst.audit_records == []


@pytest.mark.parametrize("bad_key", ["", None, 99, False])
def test_settlement_settle_rejects_malformed_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.settle("tx-1", bad_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert src.balance == 5000
    assert dst.balance == 1000
    assert src.balance + dst.balance == 6000
    assert src.audit_records == []


def test_settlement_settle_rejects_missing_wrong_state_and_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    assert svc.settle("missing-tx", "key-1") is False

    # Cannot settle from PENDING
    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True
    assert svc.settle("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"
    assert svc.processed_keys == set()

    # Mismatched key in PROCESSING raises IdempotencyMismatchError
    assert svc.begin_processing("tx-1", "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        svc.settle("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert src.balance == 5000
    assert dst.balance == 1000
    assert src.balance + dst.balance == 6000
    assert src.audit_records == []
    assert dst.audit_records == []


def test_settlement_settle_rejects_duplicate_replay_and_terminal_states() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    assert svc.initiate("tx-1", src, dst, 500, "key-dup") is True
    assert svc.begin_processing("tx-1", "key-dup") is True
    assert svc.settle("tx-1", "key-dup") is True
    assert svc.get_state("tx-1") == "SETTLED"
    assert svc.processed_keys == {"key-dup"}

    # Replay on same tx_id
    assert svc.settle("tx-1", "key-dup") is False
    # Replay on a different tx_id sharing the same idempotency_key
    assert svc.initiate("tx-2", src, dst, 500, "key-dup") is True
    assert svc.begin_processing("tx-2", "key-dup") is True
    assert svc.settle("tx-2", "key-dup") is False
    assert svc.get_state("tx-2") == "PROCESSING"

    # Refunded tx cannot be re-settled even with a fresh key check
    assert svc.refund("tx-1", "key-dup") is True
    assert svc.get_state("tx-1") == "REFUNDED"
    assert svc.settle("tx-1", "key-dup") is False
    assert src.balance == 5000
    assert dst.balance == 1000
    assert src.balance + dst.balance == 6000


def test_settlement_settle_transitions_to_failed_on_insufficient_funds() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 1000)
    dst = sut.Account("bob", 200)

    # 1001 cents requires 1001 + 100 fee = 1101 > 1000
    assert svc.initiate("tx-fail", src, dst, 1001, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True

    result = svc.settle("tx-fail", "key-fail")

    assert result is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in svc.processed_keys
    assert svc.processed_keys == set()
    assert src.balance == 1000
    assert dst.balance == 200
    assert src.balance + dst.balance == 1200
    assert src.audit_records == []
    assert dst.audit_records == []

    # Cannot re-settle or refund a FAILED transaction
    assert svc.settle("tx-fail", "key-fail") is False
    assert svc.refund("tx-fail", "key-fail") is False
    assert svc.get_state("tx-fail") == "FAILED"


@pytest.mark.parametrize("bad_key", ["", None, 7, False])
def test_settlement_refund_rejects_malformed_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.refund("tx-1", bad_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "SETTLED"
    assert src.balance == 4500
    assert dst.balance == 1500
    assert src.balance + dst.balance == 6000


def test_settlement_refund_rejects_missing_non_settled_and_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    assert svc.refund("missing-tx", "key-1") is False

    # PENDING cannot be refunded
    assert svc.initiate("tx-1", src, dst, 500, "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"

    # PROCESSING cannot be refunded
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # SETTLED with wrong key raises IdempotencyMismatchError
    assert svc.settle("tx-1", "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        svc.refund("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "SETTLED"
    assert src.balance == 4500
    assert dst.balance == 1500
    assert src.balance + dst.balance == 6000


# ---------------------------------------------------------------------------
# 2. Boundary, Fee, Audit Log, Exception & Positive Parity Tests
# ---------------------------------------------------------------------------


def test_calculate_fee_exact_boundaries() -> None:
    sut = _load_sut()

    assert sut.calculate_fee(-1) == 0
    assert sut.calculate_fee(0) == 0
    assert sut.calculate_fee(1) == 0
    assert sut.calculate_fee(999) == 0
    assert sut.calculate_fee(1000) == 0
    assert sut.calculate_fee(1001) == 100
    assert sut.calculate_fee(10000) == 100
    _assert_int_cents(
        sut.calculate_fee(0),
        sut.calculate_fee(1000),
        sut.calculate_fee(1001),
    )


def test_audit_log_structure_and_values() -> None:
    sut = _load_sut()

    entry = sut.audit_log("transfer_out", "alice", 1500)

    assert entry == {"event": "transfer_out", "account_id": "alice", "amount": 1500}
    assert list(entry.keys()) == ["event", "account_id", "amount"]
    assert entry["event"] == "transfer_out"
    assert entry["account_id"] == "alice"
    assert entry["amount"] == 1500
    _assert_int_cents(entry["amount"])


def test_account_defaults_and_repr() -> None:
    sut = _load_sut()
    acc = sut.Account("alice")

    assert acc.name == "alice"
    assert acc.balance == 10000
    assert acc.audit_records == []
    assert repr(acc) == "Account('alice', balance=10000)"
    _assert_int_cents(acc.balance)


def test_constants_and_exception_hierarchy() -> None:
    sut = _load_sut()

    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")
    assert issubclass(sut.InvalidIdempotencyKeyError, ValueError)
    assert issubclass(sut.IdempotencyMismatchError, ValueError)
    assert sut.InvalidIdempotencyKeyError is not sut.IdempotencyMismatchError


def test_account_transfer_boundary_1000_cents_no_fee() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 1000)
    dst = sut.Account("bob", 500)

    result = src.transfer(1000, dst)

    assert result is True
    assert src.balance == 0
    assert dst.balance == 1500
    assert src.balance + dst.balance == 1500
    assert src.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert dst.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    _assert_int_cents(src.balance, dst.balance)


def test_account_transfer_boundary_1001_cents_with_100_fee() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 1101)
    dst = sut.Account("bob", 500)

    result = src.transfer(1001, dst)

    assert result is True
    assert src.balance == 0
    assert dst.balance == 1501
    # Conservation invariant: initial (1601) - fee (100) == 1501
    assert src.balance + dst.balance == 1601 - 100
    assert src.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert dst.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]
    _assert_int_cents(src.balance, dst.balance)


def test_account_transfer_minimum_1_cent_exact_balance() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 1)
    dst = sut.Account("bob", 0)

    result = src.transfer(1, dst)

    assert result is True
    assert src.balance == 0
    assert dst.balance == 1
    assert src.balance + dst.balance == 1
    assert src.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1}]
    assert dst.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1}]
    _assert_int_cents(src.balance, dst.balance)


def test_module_transfer_positive_with_fee_and_audit() -> None:
    sut = _load_sut()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    result = sut.transfer(src, dst, 2000)

    assert result is True
    assert src.balance == 2900
    assert dst.balance == 3000
    assert src.balance + dst.balance == 6000 - 100
    assert src.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert dst.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]
    _assert_int_cents(src.balance, dst.balance)


def test_settlement_full_lifecycle_initiate_process_settle_refund() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 10000)
    dst = sut.Account("bob", 2000)

    assert svc.get_state("tx-life") is None

    assert svc.initiate("tx-life", src, dst, 800, "key-life") is True
    assert svc.get_state("tx-life") == "PENDING"
    assert svc.transactions["tx-life"]["amount"] == 800
    assert svc.transactions["tx-life"]["idempotency_key"] == "key-life"
    assert src.balance == 10000
    assert dst.balance == 2000
    assert src.balance + dst.balance == 12000

    assert svc.begin_processing("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "PROCESSING"
    assert src.balance == 10000
    assert dst.balance == 2000

    assert svc.settle("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert svc.processed_keys == {"key-life"}
    assert src.balance == 9200
    assert dst.balance == 2800
    assert src.balance + dst.balance == 12000
    assert src.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 800}]
    assert dst.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 800}]

    assert svc.refund("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert src.balance == 10000
    assert dst.balance == 2000
    assert src.balance + dst.balance == 12000
    _assert_int_cents(src.balance, dst.balance)

    # Cannot refund a second time
    assert svc.refund("tx-life", "key-life") is False
    assert svc.get_state("tx-life") == "REFUNDED"
    assert src.balance == 10000
    assert dst.balance == 2000
    assert src.balance + dst.balance == 12000


def test_settlement_settle_with_fee_records_exact_balances_and_audit() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    src = sut.Account("alice", 5000)
    dst = sut.Account("bob", 1000)

    assert svc.initiate("tx-fee", src, dst, 1500, "key-fee") is True
    assert svc.begin_processing("tx-fee", "key-fee") is True
    assert svc.settle("tx-fee", "key-fee") is True

    assert svc.get_state("tx-fee") == "SETTLED"
    assert svc.processed_keys == {"key-fee"}
    assert src.balance == 3400
    assert dst.balance == 2500
    assert src.balance + dst.balance == 6000 - 100
    assert src.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1500}]
    assert dst.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1500}]
    _assert_int_cents(src.balance, dst.balance)
