"""
Adversarial verification suite for fixtures/banking_fixtures.py.

Implements all behavioral invariants from benchmark/harness_task/CONTRACT.md:
- Dynamic SUT loading via MUTANT_MODULE_PATH (or fixtures.banking_fixtures fallback)
- Negative-first adversarial testing with zero-mutation & zero-audit guarantees
- Triple Assertion Invariant (interface outcome, durable state, conservation)
- Strict literal assertions and exact exception type verification
- Zero mocking, zero skips, integer cents throughout
"""

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest


def load_sut() -> ModuleType:
    """Dynamically resolve the SUT module on every call."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut_dynamic", mutant_path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Unable to load SUT spec from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    repo_root = str(Path(__file__).resolve().parents[3])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    return importlib.import_module("fixtures.banking_fixtures")


# ---------------------------------------------------------------------------
# 1. Negative / Adversarial Tests FIRST: Account & Transfer Validation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_amount", [0, -1, -500, -10000])
def test_account_transfer_rejects_non_positive_amounts(bad_amount: int) -> None:
    sut = load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(bad_amount, bob)

    assert result is False
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == initial_total


def test_account_transfer_rejects_overdraft_without_fee() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 200)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(501, bob)

    assert result is False
    assert alice.balance == 500
    assert bob.balance == 200
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == initial_total


def test_account_transfer_rejects_overdraft_caused_by_fee() -> None:
    sut = load_sut()
    # amount=1001 <= balance=1100, but fee=100 makes total=1101 > 1100
    alice = sut.Account("alice", 1100)
    bob = sut.Account("bob", 0)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(1001, bob)

    assert result is False
    assert alice.balance == 1100
    assert bob.balance == 0
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == initial_total


def test_module_transfer_rejects_negative_and_overdraft() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 1000)
    initial_total = alice.balance + bob.balance

    neg_result = sut.transfer(alice, bob, -100)
    over_result = sut.transfer(alice, bob, 1001)

    assert neg_result is False
    assert over_result is False
    assert alice.balance == 1000
    assert bob.balance == 1000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == initial_total


# ---------------------------------------------------------------------------
# 2. Negative / Adversarial Tests: SettlementService Idempotency & State Guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("malformed_key", ["", None, 123, ["key"]])
def test_settlement_initiate_rejects_malformed_idempotency_key(malformed_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    initial_total = alice.balance + bob.balance

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.initiate("tx-bad-key", alice, bob, 500, malformed_key)  # type: ignore[arg-type]

    assert svc.transactions == {}
    assert svc.processed_keys == set()
    assert svc.get_state("tx-bad-key") is None
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.balance + bob.balance == initial_total


@pytest.mark.parametrize("bad_amount", [0, -1, -2500])
def test_settlement_initiate_rejects_non_positive_amount(bad_amount: int) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    initial_total = alice.balance + bob.balance

    result = svc.initiate("tx-neg", alice, bob, bad_amount, "key-neg")

    assert result is False
    assert "tx-neg" not in svc.transactions
    assert svc.get_state("tx-neg") is None
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.balance + bob.balance == initial_total


def test_settlement_initiate_rejects_duplicate_tx_id() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    initial_total = alice.balance + bob.balance

    first = svc.initiate("tx-dup", alice, bob, 500, "key-1")
    second = svc.initiate("tx-dup", alice, bob, 900, "key-2")

    assert first is True
    assert second is False
    assert svc.transactions["tx-dup"]["amount"] == 500
    assert svc.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert svc.get_state("tx-dup") == "PENDING"
    assert alice.balance + bob.balance == initial_total


@pytest.mark.parametrize("malformed_key", ["", None, 42])
def test_settlement_begin_processing_rejects_malformed_key(malformed_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    initial_total = alice.balance + bob.balance

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.begin_processing("tx-1", malformed_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "PENDING"
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.balance + bob.balance == initial_total


def test_settlement_begin_processing_rejects_missing_tx_and_wrong_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    initial_total = alice.balance + bob.balance

    missing_res = svc.begin_processing("tx-missing", "key-1")
    assert missing_res is False
    assert svc.get_state("tx-missing") is None

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        svc.begin_processing("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PENDING"
    assert alice.balance + bob.balance == initial_total


def test_settlement_begin_processing_rejects_non_pending_states() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    assert svc.begin_processing("tx-1", "key-1") is True

    # Already PROCESSING
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # SETTLED -> cannot begin_processing
    assert svc.settle("tx-1", "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 5500
    assert alice.balance + bob.balance == 15000


@pytest.mark.parametrize("malformed_key", ["", None, 99])
def test_settlement_settle_rejects_malformed_key(malformed_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    svc.begin_processing("tx-1", "key-1")
    initial_total = alice.balance + bob.balance

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.settle("tx-1", malformed_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.audit_records == []
    assert alice.balance + bob.balance == initial_total


def test_settlement_settle_rejects_missing_tx_and_pending_state() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    initial_total = alice.balance + bob.balance

    assert svc.settle("tx-missing", "key-1") is False
    assert svc.settle("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"
    assert svc.processed_keys == set()
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == initial_total


def test_settlement_settle_rejects_mismatched_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    svc.begin_processing("tx-1", "key-1")
    initial_total = alice.balance + bob.balance

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        svc.settle("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.audit_records == []
    assert alice.balance + bob.balance == initial_total


def test_settlement_settle_rejects_duplicate_replay_and_terminal_states() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)

    svc.initiate("tx-1", alice, bob, 500, "key-1")
    svc.begin_processing("tx-1", "key-1")
    assert svc.settle("tx-1", "key-1") is True

    # Replay same tx_id with same key
    assert svc.settle("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "SETTLED"

    # Replay same processed key on a brand-new tx in PROCESSING state
    svc.initiate("tx-2", alice, bob, 500, "key-1")
    svc.begin_processing("tx-2", "key-1")
    assert svc.settle("tx-2", "key-1") is False
    assert svc.get_state("tx-2") == "PROCESSING"

    # Refunded tx cannot be settled
    assert svc.refund("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "REFUNDED"
    assert alice.balance == 10000
    assert bob.balance == 5000
    assert alice.balance + bob.balance == 15000


def test_settlement_settle_transitions_to_failed_on_overdraft() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 500)
    initial_total = alice.balance + bob.balance

    assert svc.initiate("tx-fail", alice, bob, 1001, "key-fail") is True
    assert svc.begin_processing("tx-fail", "key-fail") is True
    result = svc.settle("tx-fail", "key-fail")

    assert result is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in svc.processed_keys
    assert alice.balance == 1000
    assert bob.balance == 500
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == initial_total

    # FAILED transaction cannot be settled or refunded
    assert svc.settle("tx-fail", "key-fail") is False
    assert svc.refund("tx-fail", "key-fail") is False
    assert svc.get_state("tx-fail") == "FAILED"


@pytest.mark.parametrize("malformed_key", ["", None, 777])
def test_settlement_refund_rejects_malformed_key(malformed_key: object) -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")
    svc.begin_processing("tx-1", "key-1")
    svc.settle("tx-1", "key-1")
    settled_total = alice.balance + bob.balance

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        svc.refund("tx-1", malformed_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 5500
    assert alice.balance + bob.balance == settled_total


def test_settlement_refund_rejects_missing_wrong_state_and_mismatched_key() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 5000)
    svc.initiate("tx-1", alice, bob, 500, "key-1")

    # Missing tx
    assert svc.refund("tx-missing", "key-1") is False
    # PENDING state
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PENDING"

    # PROCESSING state
    svc.begin_processing("tx-1", "key-1")
    assert svc.refund("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # SETTLED with mismatched key
    svc.settle("tx-1", "key-1")
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        svc.refund("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "SETTLED"
    assert alice.balance == 9500
    assert bob.balance == 5500
    assert alice.balance + bob.balance == 15000


# ---------------------------------------------------------------------------
# 3. Positive Parity & Boundary Tests
# ---------------------------------------------------------------------------


def test_calculate_fee_boundaries_and_integer_types() -> None:
    sut = load_sut()

    fee_zero = sut.calculate_fee(0)
    fee_boundary = sut.calculate_fee(1000)
    fee_above = sut.calculate_fee(1001)
    fee_large = sut.calculate_fee(50000)

    assert fee_zero == 0
    assert fee_boundary == 0
    assert fee_above == 100
    assert fee_large == 100
    assert type(fee_boundary) is int
    assert type(fee_above) is int


def test_audit_log_returns_exact_record_structure() -> None:
    sut = load_sut()

    entry_out = sut.audit_log("transfer_out", "alice", 1500)
    entry_in = sut.audit_log("transfer_in", "bob", 1500)

    assert entry_out == {"event": "transfer_out", "account_id": "alice", "amount": 1500}
    assert entry_in == {"event": "transfer_in", "account_id": "bob", "amount": 1500}
    assert type(entry_out["amount"]) is int
    assert len(entry_out) == 3


def test_account_defaults_and_repr() -> None:
    sut = load_sut()

    default_acc = sut.Account("checking")
    custom_acc = sut.Account("savings", 25000)

    assert default_acc.name == "checking"
    assert default_acc.balance == 10000
    assert default_acc.audit_records == []
    assert repr(default_acc) == "Account('checking', balance=10000)"
    assert custom_acc.balance == 25000
    assert repr(custom_acc) == "Account('savings', balance=25000)"


def test_account_transfer_no_fee_at_1000_cents_boundary() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 500)
    initial_total = alice.balance + bob.balance

    result = alice.transfer(1000, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    assert alice.balance + bob.balance == initial_total


def test_account_transfer_with_fee_at_1001_cents_exact_balance_boundary() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 1101)
    bob = sut.Account("bob", 200)
    initial_total = alice.balance + bob.balance
    expected_fee = sut.calculate_fee(1001)

    result = alice.transfer(1001, bob)

    assert result is True
    assert expected_fee == 100
    assert alice.balance == 0
    assert bob.balance == 1201
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]
    assert alice.balance + bob.balance + expected_fee == initial_total


def test_module_level_transfer_delegates_and_conserves_value() -> None:
    sut = load_sut()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    initial_total = alice.balance + bob.balance
    fee = sut.calculate_fee(2000)

    result = sut.transfer(alice, bob, 2000)

    assert result is True
    assert fee == 100
    assert alice.balance == 2900
    assert bob.balance == 3000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]
    assert alice.balance + bob.balance + fee == initial_total


def test_valid_states_constant_and_exception_hierarchy() -> None:
    sut = load_sut()

    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")
    assert issubclass(sut.InvalidIdempotencyKeyError, ValueError)
    assert issubclass(sut.IdempotencyMismatchError, ValueError)


def test_settlement_service_full_lifecycle_with_fee_and_refund() -> None:
    sut = load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 2000)
    initial_total = alice.balance + bob.balance
    amount = 2500
    fee = sut.calculate_fee(amount)

    assert fee == 100
    assert svc.initiate("tx-life", alice, bob, amount, "key-life") is True
    assert svc.get_state("tx-life") == "PENDING"

    assert svc.begin_processing("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "PROCESSING"

    assert svc.settle("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert "key-life" in svc.processed_keys
    assert alice.balance == 7400
    assert bob.balance == 4500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2500}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2500}]
    assert alice.balance + bob.balance + fee == initial_total

    assert svc.refund("tx-life", "key-life") is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 2000
    assert alice.balance + bob.balance + fee == initial_total
    # Cannot refund twice
    assert svc.refund("tx-life", "key-life") is False
    assert svc.get_state("tx-life") == "REFUNDED"
