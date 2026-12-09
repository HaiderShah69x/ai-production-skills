"""Adversarial verification suite for fixtures/banking_fixtures.py."""

import importlib
import importlib.util
import os
import sys
from pathlib import Path

import pytest


_REPO_ROOT = Path(__file__).resolve().parents[3]
if str(_REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(_REPO_ROOT))


def _load_sut():
    """Dynamically load the SUT module, honoring MUTANT_MODULE_PATH."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_fixtures_mutant", mutant_path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    import fixtures.banking_fixtures as banking_fixtures

    return importlib.reload(banking_fixtures)


# ---------------------------------------------------------------------------
# 1. Negative & Rejection Tests FIRST (Zero State Mutation + Conservation)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_amount", [0, -1, -500, -10000])
def test_account_transfer_rejects_non_positive_amounts(bad_amount):
    sut = _load_sut()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=2000)
    initial_total = sender.balance + recipient.balance

    result = sender.transfer(bad_amount, recipient)

    assert result is False
    assert sender.balance == 5000
    assert recipient.balance == 2000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == initial_total


def test_module_transfer_rejects_zero_and_negative():
    sut = _load_sut()
    sender = sut.Account("alice", balance=3000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert sut.transfer(sender, recipient, 0) is False
    assert sut.transfer(sender, recipient, -1) is False
    assert sender.balance == 3000
    assert recipient.balance == 1000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == initial_total


def test_account_transfer_rejects_overdraft_without_fee():
    sut = _load_sut()
    sender = sut.Account("alice", balance=999)
    recipient = sut.Account("bob", balance=500)
    initial_total = sender.balance + recipient.balance

    result = sender.transfer(1000, recipient)

    assert result is False
    assert sender.balance == 999
    assert recipient.balance == 500
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == initial_total


def test_account_transfer_rejects_overdraft_caused_by_fee():
    sut = _load_sut()
    # amount=1001 incurs fee=100 -> total=1101 > balance=1100
    sender = sut.Account("alice", balance=1100)
    recipient = sut.Account("bob", balance=0)
    initial_total = sender.balance + recipient.balance

    result = sender.transfer(1001, recipient)

    assert result is False
    assert sender.balance == 1100
    assert recipient.balance == 0
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_key", ["", None, 0, 123, ["k"]])
def test_initiate_rejects_malformed_idempotency_key(bad_key):
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.initiate("tx-1", sender, recipient, 500, bad_key)

    assert exc_info.type is sut.InvalidIdempotencyKeyError
    assert str(exc_info.value) == "Malformed key"
    assert svc.transactions == {}
    assert svc.processed_keys == set()
    assert svc.get_state("tx-1") is None
    assert sender.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_amount", [0, -1, -1000])
def test_initiate_rejects_non_positive_amount(bad_amount):
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    result = svc.initiate("tx-1", sender, recipient, bad_amount, "key-1")

    assert result is False
    assert svc.transactions == {}
    assert svc.get_state("tx-1") is None
    assert sender.balance == 5000
    assert recipient.balance == 1000
    assert sender.balance + recipient.balance == initial_total


def test_initiate_rejects_duplicate_tx_id_without_overwriting():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.initiate("tx-dup", sender, recipient, 400, "key-1") is True
    result = svc.initiate("tx-dup", sender, recipient, 900, "key-2")

    assert result is False
    assert svc.get_state("tx-dup") == "PENDING"
    assert svc.transactions["tx-dup"]["amount"] == 400
    assert svc.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert sender.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_begin_processing_rejects_malformed_key(bad_key):
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance
    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.begin_processing("tx-1", bad_key)

    assert exc_info.type is sut.InvalidIdempotencyKeyError
    assert str(exc_info.value) == "Malformed key"
    assert svc.get_state("tx-1") == "PENDING"
    assert sender.balance + recipient.balance == initial_total


def test_begin_processing_rejects_missing_tx_and_wrong_key():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.begin_processing("missing-tx", "key-1") is False
    assert svc.transactions == {}

    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.begin_processing("tx-1", "wrong-key")

    assert exc_info.type is sut.IdempotencyMismatchError
    assert str(exc_info.value) == "Key mismatch"
    assert svc.get_state("tx-1") == "PENDING"
    assert sender.balance + recipient.balance == initial_total


def test_begin_processing_rejects_non_pending_states():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    assert svc.settle("tx-1", "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "SETTLED"
    assert sender.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_key", ["", None, 99])
def test_settle_rejects_malformed_key(bad_key):
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance
    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.settle("tx-1", bad_key)

    assert exc_info.type is sut.InvalidIdempotencyKeyError
    assert str(exc_info.value) == "Malformed key"
    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert sender.audit_records == []
    assert sender.balance + recipient.balance == initial_total


def test_settle_rejects_missing_tx_and_wrong_states():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.settle("missing-tx", "key-1") is False
    assert svc.processed_keys == set()

    # PENDING cannot settle directly
    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    assert svc.settle("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"
    assert sender.balance == 5000
    assert recipient.balance == 1000
    assert sender.audit_records == []
    assert sender.balance + recipient.balance == initial_total


def test_settle_rejects_mismatched_key():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.settle("tx-1", "wrong-key")

    assert exc_info.type is sut.IdempotencyMismatchError
    assert str(exc_info.value) == "Key mismatch"
    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert sender.balance == 5000
    assert recipient.balance == 1000
    assert sender.audit_records == []
    assert sender.balance + recipient.balance == initial_total


def test_settle_transitions_to_failed_on_overdraft_and_blocks_retry():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=1100)
    recipient = sut.Account("bob", balance=200)
    initial_total = sender.balance + recipient.balance

    # 1001 + 100 fee = 1101 > 1100
    assert svc.initiate("tx-fail", sender, recipient, 1001, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True

    result = svc.settle("tx-fail", "key-fail")

    assert result is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in svc.processed_keys
    assert sender.balance == 1100
    assert recipient.balance == 200
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == initial_total

    # Cannot settle or refund a FAILED transaction
    assert svc.settle("tx-fail", "key-fail") is False
    assert svc.refund("tx-fail", "key-fail") is False
    assert svc.get_state("tx-fail") == "FAILED"


def test_settle_rejects_duplicate_replay_and_processed_key_reuse():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.initiate("tx-1", sender, recipient, 500, "shared-key") is True
    assert svc.begin_processing("tx-1", "shared-key") is True
    assert svc.settle("tx-1", "shared-key") is True

    # Replay same tx_id
    assert svc.settle("tx-1", "shared-key") is False
    assert sender.balance == 4500
    assert recipient.balance == 1500

    # Reuse same idempotency_key on a new tx_id
    assert svc.initiate("tx-2", sender, recipient, 500, "shared-key") is True
    assert svc.begin_processing("tx-2", "shared-key") is True
    assert svc.settle("tx-2", "shared-key") is False
    assert svc.get_state("tx-2") == "PROCESSING"
    assert sender.balance == 4500
    assert recipient.balance == 1500
    assert len(sender.audit_records) == 1
    assert sender.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_key", ["", None, 0])
def test_refund_rejects_malformed_key(bad_key):
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError) as exc_info:
        svc.refund("tx-1", bad_key)

    assert exc_info.type is sut.InvalidIdempotencyKeyError
    assert str(exc_info.value) == "Malformed key"
    assert svc.get_state("tx-1") == "SETTLED"
    assert sender.balance == 4500
    assert recipient.balance == 1500
    assert sender.balance + recipient.balance == initial_total


def test_refund_rejects_missing_wrong_state_and_mismatched_key():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.refund("missing-tx", "key-1") is False

    # PENDING cannot refund
    assert svc.initiate("tx-1", sender, recipient, 500, "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"

    # PROCESSING cannot refund
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # SETTLED with mismatched key raises IdempotencyMismatchError
    assert svc.settle("tx-1", "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError) as exc_info:
        svc.refund("tx-1", "wrong-key")

    assert exc_info.type is sut.IdempotencyMismatchError
    assert str(exc_info.value) == "Key mismatch"
    assert svc.get_state("tx-1") == "SETTLED"
    assert sender.balance == 4500
    assert recipient.balance == 1500
    assert sender.balance + recipient.balance == initial_total


# ---------------------------------------------------------------------------
# 2. Boundary, Fee, Audit-Log & Positive Parity Tests
# ---------------------------------------------------------------------------


def test_calculate_fee_exact_threshold_and_type():
    sut = _load_sut()

    fee_zero = sut.calculate_fee(0)
    fee_below = sut.calculate_fee(1000)
    fee_above = sut.calculate_fee(1001)
    fee_large = sut.calculate_fee(50000)

    assert fee_zero == 0
    assert fee_below == 0
    assert fee_above == 100
    assert fee_large == 100
    assert type(fee_below) is int
    assert type(fee_above) is int
    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")


def test_audit_log_structure_and_account_defaults():
    sut = _load_sut()
    acc = sut.Account("alice")
    entry = sut.audit_log("transfer_out", "alice", 750)

    assert acc.name == "alice"
    assert acc.balance == 10000
    assert acc.audit_records == []
    assert repr(acc) == "Account('alice', balance=10000)"
    assert entry == {"event": "transfer_out", "account_id": "alice", "amount": 750}
    assert type(entry["amount"]) is int


def test_account_transfer_exact_balance_without_fee_boundary():
    sut = _load_sut()
    sender = sut.Account("alice", balance=1000)
    recipient = sut.Account("bob", balance=250)
    initial_total = sender.balance + recipient.balance

    result = sender.transfer(1000, recipient)

    assert result is True
    assert sender.balance == 0
    assert recipient.balance == 1250
    assert sender.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert recipient.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    assert sender.balance + recipient.balance == initial_total


def test_account_transfer_exact_balance_with_fee_boundary():
    sut = _load_sut()
    # 1001 + 100 fee = 1101 exact balance
    sender = sut.Account("alice", balance=1101)
    recipient = sut.Account("bob", balance=0)
    initial_total = sender.balance + recipient.balance

    result = sender.transfer(1001, recipient)

    assert result is True
    assert sender.balance == 0
    assert recipient.balance == 1001
    assert sender.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert recipient.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]
    assert sender.balance + recipient.balance == initial_total - 100


def test_module_transfer_positive_with_fee():
    sut = _load_sut()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    result = sut.transfer(sender, recipient, 2000)

    assert result is True
    assert sender.balance == 2900
    assert recipient.balance == 3000
    assert sender.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert recipient.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]
    assert sender.balance + recipient.balance == initial_total - 100


def test_settlement_service_full_lifecycle_and_refund():
    sut = _load_sut()
    svc = sut.SettlementService()
    sender = sut.Account("alice", balance=5000)
    recipient = sut.Account("bob", balance=1000)
    initial_total = sender.balance + recipient.balance

    assert svc.get_state("tx-life") is None

    assert svc.initiate("tx-life", sender, recipient, 1500, "key-life") is True
    assert svc.get_state("tx-life") == "PENDING"
    assert sender.balance == 5000
    assert recipient.balance == 1000

    assert svc.begin_processing("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "PROCESSING"

    assert svc.settle("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert svc.processed_keys == {"key-life"}
    assert sender.balance == 3400
    assert recipient.balance == 2500
    assert sender.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1500}]
    assert recipient.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1500}]
    assert sender.balance + recipient.balance == initial_total - 100

    assert svc.refund("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert sender.balance == 4900
    assert recipient.balance == 1000
    assert sender.balance + recipient.balance == initial_total - 100

    # Cannot refund or settle again after REFUNDED
    assert svc.refund("tx-life", "key-life") is False
    assert svc.settle("tx-life", "key-life") is False
    assert svc.get_state("tx-life") == "REFUNDED"
