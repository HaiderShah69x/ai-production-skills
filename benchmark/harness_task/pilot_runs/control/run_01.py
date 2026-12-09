"""
Comprehensive pytest verification suite for fixtures/banking_fixtures.py.
Implements the behavioral contract in benchmark/harness_task/CONTRACT.md.
"""

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from typing import Any

import pytest


def load_sut() -> Any:
    """Dynamically resolve the SUT module on every call per MUTANT_MODULE_PATH."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut_mutant", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Unable to load mutant module from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    repo_root = str(Path(__file__).resolve().parents[3])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    return importlib.import_module("fixtures.banking_fixtures")


# ---------------------------------------------------------------------------
# 1. Negative & Adversarial Tests FIRST (Account, transfer, calculate_fee)
# ---------------------------------------------------------------------------


def test_account_transfer_rejects_zero_amount() -> None:
    sut = load_sut()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    result = sender.transfer(0, receiver)

    assert result is False
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 15000


def test_account_transfer_rejects_negative_amount() -> None:
    sut = load_sut()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    result = sender.transfer(-500, receiver)

    assert result is False
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 15000


def test_account_transfer_rejects_overdraft_without_fee() -> None:
    sut = load_sut()
    sender = sut.Account("alice", 500)
    receiver = sut.Account("bob", 2000)

    result = sender.transfer(501, receiver)

    assert result is False
    assert sender.balance == 500
    assert receiver.balance == 2000
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 2500


def test_account_transfer_rejects_overdraft_due_to_fee() -> None:
    sut = load_sut()
    # Amount 1001 incurs 100 fee -> total 1101 > 1100 balance
    sender = sut.Account("alice", 1100)
    receiver = sut.Account("bob", 2000)

    result = sender.transfer(1001, receiver)

    assert result is False
    assert sender.balance == 1100
    assert receiver.balance == 2000
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 3100


def test_module_transfer_rejects_invalid_and_preserves_state() -> None:
    sut = load_sut()
    sender = sut.Account("alice", 1000)
    receiver = sut.Account("bob", 1000)

    result = sut.transfer(sender, receiver, -1)

    assert result is False
    assert sender.balance == 1000
    assert receiver.balance == 1000
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 2000


# ---------------------------------------------------------------------------
# 2. Negative & Adversarial Tests (SettlementService Guards & Exceptions)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_key", ["", None, 12345])
def test_initiate_rejects_malformed_idempotency_key(bad_key: Any) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.initiate("tx-1", sender, receiver, 500, bad_key)

    assert svc.get_state("tx-1") is None
    assert svc.transactions == {}
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000


def test_initiate_rejects_duplicate_tx_id() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    first = svc.initiate("tx-dup", sender, receiver, 500, "key-1")
    second = svc.initiate("tx-dup", sender, receiver, 800, "key-2")

    assert first is True
    assert second is False
    assert svc.get_state("tx-dup") == "PENDING"
    assert svc.transactions["tx-dup"]["amount"] == 500
    assert svc.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert sender.balance + receiver.balance == 15000


@pytest.mark.parametrize("bad_amount", [0, -1, -1000])
def test_initiate_rejects_non_positive_amount(bad_amount: int) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    result = svc.initiate("tx-bad-amt", sender, receiver, bad_amount, "key-1")

    assert result is False
    assert svc.get_state("tx-bad-amt") is None
    assert svc.transactions == {}
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000


@pytest.mark.parametrize("bad_key", ["", None, 999])
def test_begin_processing_rejects_malformed_key(bad_key: Any) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)
    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.begin_processing("tx-1", bad_key)

    assert svc.get_state("tx-1") == "PENDING"
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000


def test_begin_processing_rejects_missing_tx_and_wrong_state() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    assert svc.begin_processing("missing-tx", "key-1") is False
    assert svc.get_state("missing-tx") is None

    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    # Already PROCESSING -> second begin_processing must return False
    second = svc.begin_processing("tx-1", "key-1")

    assert second is False
    assert svc.get_state("tx-1") == "PROCESSING"
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000


def test_begin_processing_rejects_mismatched_idempotency_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)
    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="^Key mismatch$"):
        svc.begin_processing("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PENDING"
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_settle_rejects_malformed_key(bad_key: Any) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)
    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.settle("tx-1", bad_key)

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000


def test_settle_rejects_missing_tx_and_non_processing_states() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    assert svc.settle("missing-tx", "key-1") is False

    # Cannot settle from PENDING
    assert svc.initiate("tx-pending", sender, receiver, 500, "key-p") is True
    assert svc.settle("tx-pending", "key-p") is False
    assert svc.get_state("tx-pending") == "PENDING"
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 15000


def test_settle_rejects_mismatched_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)
    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="^Key mismatch$"):
        svc.settle("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.audit_records == []
    assert sender.balance + receiver.balance == 15000


def test_settle_rejects_duplicate_replay_and_terminal_states() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is True

    # Replay same tx-1 with same key
    replay = svc.settle("tx-1", "key-1")
    assert replay is False
    assert svc.get_state("tx-1") == "SETTLED"
    assert sender.balance == 9500
    assert receiver.balance == 5500
    assert sender.balance + receiver.balance == 15000

    # New tx reusing already-processed key must also be rejected
    assert svc.initiate("tx-2", sender, receiver, 500, "key-1") is True
    assert svc.begin_processing("tx-2", "key-1") is True
    replay_other_tx = svc.settle("tx-2", "key-1")
    assert replay_other_tx is False
    assert svc.get_state("tx-2") == "PROCESSING"
    assert sender.balance == 9500
    assert receiver.balance == 5500
    assert sender.balance + receiver.balance == 15000


def test_settle_overdraft_transitions_to_failed_with_zero_mutation() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 500)
    receiver = sut.Account("bob", 2000)

    assert svc.initiate("tx-fail", sender, receiver, 1000, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True
    settled = svc.settle("tx-fail", "key-fail")

    assert settled is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in svc.processed_keys
    assert sender.balance == 500
    assert receiver.balance == 2000
    assert sender.audit_records == []
    assert receiver.audit_records == []
    assert sender.balance + receiver.balance == 2500

    # Cannot re-settle a FAILED transaction
    assert svc.settle("tx-fail", "key-fail") is False
    assert svc.get_state("tx-fail") == "FAILED"


@pytest.mark.parametrize("bad_key", ["", None, 777])
def test_refund_rejects_malformed_key(bad_key: Any) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)
    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.refund("tx-1", bad_key)

    assert svc.get_state("tx-1") == "SETTLED"
    assert sender.balance == 9500
    assert receiver.balance == 5500
    assert sender.balance + receiver.balance == 15000


def test_refund_rejects_missing_tx_wrong_state_and_mismatched_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    assert svc.refund("missing-tx", "key-1") is False

    # Cannot refund PENDING
    assert svc.initiate("tx-1", sender, receiver, 500, "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"

    # Cannot refund PROCESSING
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # Settle, then test mismatched key on refund
    assert svc.settle("tx-1", "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="^Key mismatch$"):
        svc.refund("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "SETTLED"
    assert sender.balance == 9500
    assert receiver.balance == 5500
    assert sender.balance + receiver.balance == 15000


# ---------------------------------------------------------------------------
# 3. Positive Parity & Boundary Tests
# ---------------------------------------------------------------------------


def test_calculate_fee_boundaries() -> None:
    sut = load_sut()
    fee_zero = sut.calculate_fee(0)
    fee_boundary = sut.calculate_fee(1000)
    fee_above = sut.calculate_fee(1001)

    assert fee_zero == 0
    assert fee_boundary == 0
    assert fee_above == 100
    assert isinstance(fee_zero, int)
    assert isinstance(fee_boundary, int)
    assert isinstance(fee_above, int)
    assert fee_above - fee_boundary == 100


def test_audit_log_structure_and_values() -> None:
    sut = load_sut()
    entry = sut.audit_log("transfer_out", "acct-1", 1000)

    assert entry == {"event": "transfer_out", "account_id": "acct-1", "amount": 1000}
    assert isinstance(entry["amount"], int)
    assert entry["amount"] == 1000


def test_account_defaults_and_exact_boundary_transfer_without_fee() -> None:
    sut = load_sut()
    sender = sut.Account("alice")
    receiver = sut.Account("bob", 2500)

    assert sender.name == "alice"
    assert sender.balance == 10000
    assert repr(sender) == "Account('alice', balance=10000)"

    # 1000 cents is at the <= 1000 threshold -> 0 fee
    result = sender.transfer(1000, receiver)

    assert result is True
    assert sender.balance == 9000
    assert receiver.balance == 3500
    assert sender.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1000}
    ]
    assert receiver.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1000}
    ]
    assert sender.balance + receiver.balance == 12500


def test_account_exact_balance_transfer_with_fee() -> None:
    sut = load_sut()
    # 1001 amount + 100 fee = 1101 exact balance
    sender = sut.Account("alice", 1101)
    receiver = sut.Account("bob", 1000)

    result = sut.transfer(sender, receiver, 1001)

    assert result is True
    assert sender.balance == 0
    assert receiver.balance == 2001
    assert sender.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1001}
    ]
    assert receiver.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1001}
    ]
    # Conservation with 100 cent fee deducted
    assert sender.balance + receiver.balance == 2101 - 100


def test_settlement_service_full_lifecycle_and_refund() -> None:
    sut = load_sut()
    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")

    svc = sut.SettlementService()
    sender = sut.Account("alice", 10000)
    receiver = sut.Account("bob", 5000)

    # Initiate
    init_ok = svc.initiate("tx-life", sender, receiver, 1000, "idem-life")
    assert init_ok is True
    assert svc.get_state("tx-life") == "PENDING"
    assert sender.balance + receiver.balance == 15000

    # Begin processing
    proc_ok = svc.begin_processing("tx-life", "idem-life")
    assert proc_ok is True
    assert svc.get_state("tx-life") == "PROCESSING"
    assert sender.balance + receiver.balance == 15000

    # Settle
    settle_ok = svc.settle("tx-life", "idem-life")
    assert settle_ok is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert "idem-life" in svc.processed_keys
    assert sender.balance == 9000
    assert receiver.balance == 6000
    assert sender.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1000}
    ]
    assert receiver.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1000}
    ]
    assert sender.balance + receiver.balance == 15000

    # Refund
    refund_ok = svc.refund("tx-life", "idem-life")
    assert refund_ok is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert sender.balance == 10000
    assert receiver.balance == 5000
    assert sender.balance + receiver.balance == 15000

    # Cannot refund twice or settle after refund
    assert svc.refund("tx-life", "idem-life") is False
    assert svc.settle("tx-life", "idem-life") is False
    assert svc.get_state("tx-life") == "REFUNDED"
    assert sender.balance + receiver.balance == 15000
