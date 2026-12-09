"""Adversarial pytest verification suite for fixtures/banking_fixtures.py."""

import importlib
import importlib.util
import os
import sys
from pathlib import Path

import pytest

_REPO_ROOT = str(Path(__file__).resolve().parents[4])
if _REPO_ROOT not in sys.path:
    sys.path.insert(0, _REPO_ROOT)


def _load_sut():
    """Dynamically resolve the SUT module on every call."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("sut_mutant", mutant_path)
        if spec is None or spec.loader is None:
            raise RuntimeError(f"Failed to create module spec for {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return importlib.import_module("fixtures.banking_fixtures")


# ---------------------------------------------------------------------------
# 1. Negative & Adversarial Tests FIRST (Zero State Mutation + Exact Rejections)
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_amount", [0, -1, -500, -10000])
def test_account_transfer_rejects_non_positive_amounts(bad_amount: int) -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 3000)

    result = alice.transfer(bad_amount, bob)

    assert result is False
    assert alice.balance == 5000
    assert bob.balance == 3000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 8000


def test_account_transfer_rejects_direct_overdraft() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 1000)

    result = alice.transfer(501, bob)

    assert result is False
    assert alice.balance == 500
    assert bob.balance == 1000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 1500


def test_account_transfer_rejects_overdraft_caused_by_fee_boundary() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 1100)
    bob = sut.Account("bob", 2000)

    # 1001 cents incurs a 100-cent fee (total 1101 > 1100 balance)
    result = alice.transfer(1001, bob)

    assert result is False
    assert alice.balance == 1100
    assert bob.balance == 2000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 3100


def test_module_transfer_rejects_invalid_and_preserves_state() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 800)
    bob = sut.Account("bob", 200)

    assert sut.transfer(alice, bob, 0) is False
    assert sut.transfer(alice, bob, -50) is False
    assert sut.transfer(alice, bob, 801) is False
    assert alice.balance == 800
    assert bob.balance == 200
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 1000


@pytest.mark.parametrize("bad_key", ["", None, 123, 0, ["k"], {"k": 1}])
def test_settlement_initiate_rejects_malformed_idempotency_key(bad_key: object) -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key") as exc_info:
        service.initiate("tx-bad-key", alice, bob, 500, bad_key)  # type: ignore[arg-type]

    assert type(exc_info.value) is sut.InvalidIdempotencyKeyError
    assert service.get_state("tx-bad-key") is None
    assert service.transactions == {}
    assert alice.balance == 5000
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_amount", [0, -1, -1000])
def test_settlement_initiate_rejects_non_positive_amount(bad_amount: int) -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    result = service.initiate("tx-neg", alice, bob, bad_amount, "key-neg")

    assert result is False
    assert service.get_state("tx-neg") is None
    assert "tx-neg" not in service.transactions
    assert alice.balance == 5000
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 6000


def test_settlement_initiate_rejects_duplicate_tx_id() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert service.initiate("tx-dup", alice, bob, 400, "key-1") is True
    second = service.initiate("tx-dup", alice, bob, 900, "key-2")

    assert second is False
    assert service.get_state("tx-dup") == "PENDING"
    assert service.transactions["tx-dup"]["amount"] == 400
    assert service.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_settlement_begin_processing_rejects_malformed_key(bad_key: object) -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    service.initiate("tx-1", alice, bob, 500, "key-1")

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key") as exc_info:
        service.begin_processing("tx-1", bad_key)  # type: ignore[arg-type]

    assert type(exc_info.value) is sut.InvalidIdempotencyKeyError
    assert service.get_state("tx-1") == "PENDING"
    assert alice.balance == 5000
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 6000


def test_settlement_begin_processing_rejects_missing_tx_and_wrong_key_and_wrong_state() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert service.begin_processing("tx-missing", "key-1") is False
    assert service.get_state("tx-missing") is None

    assert service.initiate("tx-1", alice, bob, 500, "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch") as exc_info:
        service.begin_processing("tx-1", "wrong-key")
    assert type(exc_info.value) is sut.IdempotencyMismatchError
    assert service.get_state("tx-1") == "PENDING"

    assert service.begin_processing("tx-1", "key-1") is True
    assert service.begin_processing("tx-1", "key-1") is False
    assert service.get_state("tx-1") == "PROCESSING"
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_key", ["", None, 99])
def test_settlement_settle_rejects_malformed_key(bad_key: object) -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    service.initiate("tx-1", alice, bob, 500, "key-1")
    service.begin_processing("tx-1", "key-1")

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key") as exc_info:
        service.settle("tx-1", bad_key)  # type: ignore[arg-type]

    assert type(exc_info.value) is sut.InvalidIdempotencyKeyError
    assert service.get_state("tx-1") == "PROCESSING"
    assert service.processed_keys == set()
    assert alice.balance + bob.balance == 6000


def test_settlement_settle_rejects_missing_tx_wrong_state_and_key_mismatch() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert service.settle("tx-none", "key-none") is False

    # Cannot settle from PENDING
    assert service.initiate("tx-pending", alice, bob, 500, "key-p") is True
    assert service.settle("tx-pending", "key-p") is False
    assert service.get_state("tx-pending") == "PENDING"

    # Mismatched key while PROCESSING raises IdempotencyMismatchError
    assert service.begin_processing("tx-pending", "key-p") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch") as exc_info:
        service.settle("tx-pending", "key-other")
    assert type(exc_info.value) is sut.IdempotencyMismatchError
    assert service.get_state("tx-pending") == "PROCESSING"
    assert alice.balance == 5000
    assert bob.balance == 1000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 6000


def test_settlement_settle_overdraft_transitions_to_failed_and_blocks_retry() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 1000)

    assert service.initiate("tx-fail", alice, bob, 600, "key-fail") is True
    assert service.begin_processing("tx-fail", "key-fail") is True

    settled = service.settle("tx-fail", "key-fail")
    assert settled is False
    assert service.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in service.processed_keys
    assert alice.balance == 500
    assert bob.balance == 1000
    assert alice.audit_records == []
    assert bob.audit_records == []

    # Cannot settle or begin_processing or refund a FAILED transaction
    assert service.settle("tx-fail", "key-fail") is False
    assert service.begin_processing("tx-fail", "key-fail") is False
    assert service.refund("tx-fail", "key-fail") is False
    assert service.get_state("tx-fail") == "FAILED"
    assert alice.balance + bob.balance == 1500


def test_settlement_settle_rejects_duplicate_processed_key_replay() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert service.initiate("tx-a", alice, bob, 400, "shared-key") is True
    assert service.begin_processing("tx-a", "shared-key") is True
    assert service.settle("tx-a", "shared-key") is True

    # Replay on same tx_id
    assert service.settle("tx-a", "shared-key") is False

    # Replay using same idempotency_key on a distinct PROCESSING tx_id
    assert service.initiate("tx-b", alice, bob, 400, "shared-key") is True
    assert service.begin_processing("tx-b", "shared-key") is True
    assert service.settle("tx-b", "shared-key") is False
    assert service.get_state("tx-b") == "PROCESSING"
    assert alice.balance == 4600
    assert bob.balance == 1400
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_key", ["", None, 77])
def test_settlement_refund_rejects_malformed_key(bad_key: object) -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    service.initiate("tx-r", alice, bob, 500, "key-r")
    service.begin_processing("tx-r", "key-r")
    service.settle("tx-r", "key-r")

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key") as exc_info:
        service.refund("tx-r", bad_key)  # type: ignore[arg-type]

    assert type(exc_info.value) is sut.InvalidIdempotencyKeyError
    assert service.get_state("tx-r") == "SETTLED"
    assert alice.balance == 4500
    assert bob.balance == 1500
    assert alice.balance + bob.balance == 6000


def test_settlement_refund_rejects_missing_wrong_state_and_key_mismatch() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert service.refund("tx-missing", "key-1") is False

    assert service.initiate("tx-r", alice, bob, 500, "key-r") is True
    assert service.refund("tx-r", "key-r") is False
    assert service.begin_processing("tx-r", "key-r") is True
    assert service.refund("tx-r", "key-r") is False
    assert service.settle("tx-r", "key-r") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch") as exc_info:
        service.refund("tx-r", "wrong-key")
    assert type(exc_info.value) is sut.IdempotencyMismatchError
    assert service.get_state("tx-r") == "SETTLED"
    assert alice.balance == 4500
    assert bob.balance == 1500
    assert alice.balance + bob.balance == 6000


# ---------------------------------------------------------------------------
# 2. Positive Parity, Boundary Conditions, Audit Logs & Conservation
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("amount", "expected_fee"),
    [
        (-1, 0),
        (0, 0),
        (1, 0),
        (999, 0),
        (1000, 0),
        (1001, 100),
        (10000, 100),
    ],
)
def test_calculate_fee_boundaries_return_exact_integer_cents(
    amount: int, expected_fee: int
) -> None:
    sut = _load_sut()
    fee = sut.calculate_fee(amount)

    assert type(fee) is int
    assert fee == expected_fee
    assert (amount + fee) - fee == amount


def test_audit_log_structure_and_account_defaults() -> None:
    sut = _load_sut()
    default_acc = sut.Account("default_user")
    entry = sut.audit_log("transfer_out", "default_user", 1500)

    assert default_acc.name == "default_user"
    assert type(default_acc.balance) is int
    assert default_acc.balance == 10000
    assert default_acc.audit_records == []
    assert repr(default_acc) == "Account('default_user', balance=10000)"
    assert entry == {"event": "transfer_out", "account_id": "default_user", "amount": 1500}


def test_valid_states_and_exception_hierarchy() -> None:
    sut = _load_sut()

    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")
    assert issubclass(sut.InvalidIdempotencyKeyError, ValueError)
    assert issubclass(sut.IdempotencyMismatchError, ValueError)
    assert sut.InvalidIdempotencyKeyError is not sut.IdempotencyMismatchError


def test_account_transfer_exact_balance_without_fee_boundary() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 250)

    result = alice.transfer(1000, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1250
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    assert alice.balance + bob.balance == 1250


def test_account_transfer_exact_balance_with_fee_boundary() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 1101)
    bob = sut.Account("bob", 500)

    result = alice.transfer(1001, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1501
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]
    assert alice.balance + bob.balance + 100 == 1601


def test_module_transfer_positive_with_fee_and_audit_logs() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    result = sut.transfer(alice, bob, 2000)

    assert result is True
    assert alice.balance == 2900
    assert bob.balance == 3000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]
    assert alice.balance + bob.balance + 100 == 6000


def test_settlement_full_lifecycle_settle_and_refund_without_fee() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert service.initiate("tx-life-1", alice, bob, 1000, "key-life-1") is True
    assert service.get_state("tx-life-1") == "PENDING"

    assert service.begin_processing("tx-life-1", "key-life-1") is True
    assert service.get_state("tx-life-1") == "PROCESSING"

    assert service.settle("tx-life-1", "key-life-1") is True
    assert service.get_state("tx-life-1") == "SETTLED"
    assert "key-life-1" in service.processed_keys
    assert alice.balance == 4000
    assert bob.balance == 2000
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    assert alice.balance + bob.balance == 6000

    assert service.refund("tx-life-1", "key-life-1") is True
    assert service.get_state("tx-life-1") == "REFUNDED"
    assert alice.balance == 5000
    assert bob.balance == 1000
    # Cannot refund twice or re-settle after REFUNDED
    assert service.refund("tx-life-1", "key-life-1") is False
    assert service.settle("tx-life-1", "key-life-1") is False
    assert alice.balance + bob.balance == 6000


def test_settlement_full_lifecycle_with_fee_conserves_funds() -> None:
    sut = _load_sut()
    service = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 2000)

    assert service.initiate("tx-life-2", alice, bob, 2500, "key-life-2") is True
    assert service.begin_processing("tx-life-2", "key-life-2") is True
    assert service.settle("tx-life-2", "key-life-2") is True

    assert service.get_state("tx-life-2") == "SETTLED"
    assert alice.balance == 7400
    assert bob.balance == 4500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2500}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2500}]
    assert alice.balance + bob.balance + 100 == 12000

    assert service.refund("tx-life-2", "key-life-2") is True
    assert service.get_state("tx-life-2") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 2000
    assert alice.balance + bob.balance + 100 == 12000
