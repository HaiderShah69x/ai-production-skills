"""
Comprehensive adversarial pytest verification suite for fixtures/banking_fixtures.py.
Implements the behavioral contract in benchmark/harness_task/CONTRACT.md.
"""

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType

import pytest

_REPO_ROOT = Path(__file__).resolve().parents[3]


def _load_sut() -> ModuleType:
    """Dynamically load the SUT module on every call, respecting MUTANT_MODULE_PATH."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut_mutant", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Unable to load mutant module from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    repo_root_str = str(_REPO_ROOT)
    if repo_root_str not in sys.path:
        sys.path.insert(0, repo_root_str)
    if "fixtures.banking_fixtures" in sys.modules:
        return importlib.reload(sys.modules["fixtures.banking_fixtures"])
    return importlib.import_module("fixtures.banking_fixtures")


# ===========================================================================
# 1. NEGATIVE & ADVERSARIAL TESTS (FIRST)
# ===========================================================================


@pytest.mark.parametrize("bad_amount", [0, -1, -500, -10000])
def test_account_transfer_rejects_zero_and_negative_amounts(bad_amount: int) -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 2000)

    result = alice.transfer(bad_amount, bob)

    assert result is False
    assert alice.balance == 5000
    assert bob.balance == 2000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 7000


@pytest.mark.parametrize("bad_amount", [0, -1, -1500])
def test_module_transfer_rejects_zero_and_negative_amounts(bad_amount: int) -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 2000)

    result = sut.transfer(alice, bob, bad_amount)

    assert result is False
    assert alice.balance == 5000
    assert bob.balance == 2000
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 7000


def test_account_transfer_rejects_overdraft_without_fee() -> None:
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
    # 1001 cents incurs a 100-cent fee -> total deduction 1101 > 1100
    alice = sut.Account("alice", 1100)
    bob = sut.Account("bob", 0)

    result = alice.transfer(1001, bob)

    assert result is False
    assert alice.balance == 1100
    assert bob.balance == 0
    assert alice.audit_records == []
    assert bob.audit_records == []
    assert alice.balance + bob.balance == 1100


@pytest.mark.parametrize("bad_key", ["", None, 123, ["k"], {"k": 1}])
def test_initiate_rejects_malformed_idempotency_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.initiate("tx-1", alice, bob, 500, bad_key)  # type: ignore[arg-type]

    assert svc.transactions == {}
    assert svc.processed_keys == set()
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_begin_processing_rejects_malformed_idempotency_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.begin_processing("tx-1", bad_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "PENDING"
    assert alice.balance == 5000
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_key", ["", None, 99])
def test_settle_rejects_malformed_idempotency_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.settle("tx-1", bad_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_key", ["", None, 0])
def test_refund_rejects_malformed_idempotency_key(bad_key: object) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="^Malformed key$"):
        svc.refund("tx-1", bad_key)  # type: ignore[arg-type]

    assert svc.get_state("tx-1") == "SETTLED"
    assert alice.balance == 4500
    assert bob.balance == 1500
    assert alice.balance + bob.balance == 6000


@pytest.mark.parametrize("bad_amount", [0, -1, -250])
def test_initiate_rejects_non_positive_amount(bad_amount: int) -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    result = svc.initiate("tx-neg", alice, bob, bad_amount, "key-neg")

    assert result is False
    assert svc.transactions == {}
    assert svc.get_state("tx-neg") is None
    assert alice.balance + bob.balance == 6000


def test_initiate_rejects_duplicate_tx_id() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-dup", alice, bob, 500, "key-1") is True

    result = svc.initiate("tx-dup", alice, bob, 800, "key-2")

    assert result is False
    assert svc.transactions["tx-dup"]["amount"] == 500
    assert svc.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert svc.get_state("tx-dup") == "PENDING"
    assert alice.balance + bob.balance == 6000


def test_settlement_methods_reject_missing_tx_id() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert svc.begin_processing("missing", "key-1") is False
    assert svc.settle("missing", "key-1") is False
    assert svc.refund("missing", "key-1") is False
    assert svc.get_state("missing") is None
    assert svc.transactions == {}
    assert svc.processed_keys == set()
    assert alice.balance + bob.balance == 6000


def test_begin_processing_rejects_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="^Key mismatch$"):
        svc.begin_processing("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PENDING"
    assert alice.audit_records == []
    assert alice.balance + bob.balance == 6000


def test_settle_rejects_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="^Key mismatch$"):
        svc.settle("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "PROCESSING"
    assert svc.processed_keys == set()
    assert alice.balance == 5000
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 6000


def test_refund_rejects_mismatched_key() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True
    assert svc.settle("tx-1", "key-1") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="^Key mismatch$"):
        svc.refund("tx-1", "wrong-key")

    assert svc.get_state("tx-1") == "SETTLED"
    assert alice.balance == 4500
    assert bob.balance == 1500
    assert alice.balance + bob.balance == 6000


def test_begin_processing_rejects_non_pending_states() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)
    assert svc.initiate("tx-1", alice, bob, 500, "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is True

    # Already PROCESSING
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "PROCESSING"

    # Already SETTLED
    assert svc.settle("tx-1", "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "SETTLED"

    # Already REFUNDED
    assert svc.refund("tx-1", "key-1") is True
    assert svc.begin_processing("tx-1", "key-1") is False
    assert svc.get_state("tx-1") == "REFUNDED"
    assert alice.balance + bob.balance == 6000


def test_settle_rejects_pending_settled_refunded_and_failed_states() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 1000)

    # PENDING cannot be settled directly
    assert svc.initiate("tx-pending", alice, bob, 200, "k-p") is True
    assert svc.settle("tx-pending", "k-p") is False
    assert svc.get_state("tx-pending") == "PENDING"

    # Overdraft transitions to FAILED, and FAILED cannot be re-settled
    assert svc.initiate("tx-fail", alice, bob, 900, "k-f") is True
    assert svc.begin_processing("tx-fail", "k-f") is True
    assert svc.settle("tx-fail", "k-f") is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert svc.settle("tx-fail", "k-f") is False
    assert svc.get_state("tx-fail") == "FAILED"
    assert "k-f" not in svc.processed_keys

    # SETTLED and REFUNDED cannot be settled
    assert svc.initiate("tx-ok", alice, bob, 200, "k-ok") is True
    assert svc.begin_processing("tx-ok", "k-ok") is True
    assert svc.settle("tx-ok", "k-ok") is True
    assert svc.settle("tx-ok", "k-ok") is False
    assert svc.get_state("tx-ok") == "SETTLED"

    assert svc.refund("tx-ok", "k-ok") is True
    assert svc.settle("tx-ok", "k-ok") is False
    assert svc.get_state("tx-ok") == "REFUNDED"
    assert alice.balance + bob.balance == 1500


def test_settle_rejects_duplicate_processed_idempotency_key_across_transactions() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 5000)
    bob = sut.Account("bob", 1000)

    assert svc.initiate("tx-1", alice, bob, 500, "shared-key") is True
    assert svc.begin_processing("tx-1", "shared-key") is True
    assert svc.settle("tx-1", "shared-key") is True

    # New tx_id reusing an already-processed idempotency key
    assert svc.initiate("tx-2", alice, bob, 500, "shared-key") is True
    assert svc.begin_processing("tx-2", "shared-key") is True
    result = svc.settle("tx-2", "shared-key")

    assert result is False
    assert svc.get_state("tx-2") == "PROCESSING"
    assert alice.balance == 4500
    assert bob.balance == 1500
    assert alice.balance + bob.balance == 6000


def test_refund_rejects_non_settled_states() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 500)
    bob = sut.Account("bob", 1000)

    # PENDING
    assert svc.initiate("tx-p", alice, bob, 200, "k-p") is True
    assert svc.refund("tx-p", "k-p") is False
    assert svc.get_state("tx-p") == "PENDING"

    # PROCESSING
    assert svc.begin_processing("tx-p", "k-p") is True
    assert svc.refund("tx-p", "k-p") is False
    assert svc.get_state("tx-p") == "PROCESSING"

    # FAILED
    assert svc.initiate("tx-f", alice, bob, 900, "k-f") is True
    assert svc.begin_processing("tx-f", "k-f") is True
    assert svc.settle("tx-f", "k-f") is False
    assert svc.refund("tx-f", "k-f") is False
    assert svc.get_state("tx-f") == "FAILED"
    assert alice.balance == 500
    assert bob.balance == 1000
    assert alice.balance + bob.balance == 1500


# ===========================================================================
# 2. POSITIVE PARITY & BOUNDARY TESTS
# ===========================================================================


def test_calculate_fee_exact_boundaries() -> None:
    sut = _load_sut()
    f0 = sut.calculate_fee(0)
    f999 = sut.calculate_fee(999)
    f1000 = sut.calculate_fee(1000)
    f1001 = sut.calculate_fee(1001)
    f5000 = sut.calculate_fee(5000)

    assert f0 == 0
    assert f999 == 0
    assert f1000 == 0
    assert f1001 == 100
    assert f5000 == 100
    assert isinstance(f1000, int)
    assert isinstance(f1001, int)
    assert f0 + f999 + f1000 + f1001 + f5000 == 200


def test_audit_log_structure_and_values() -> None:
    sut = _load_sut()
    entry = sut.audit_log("transfer_out", "acct-1", 1500)

    assert entry == {"event": "transfer_out", "account_id": "acct-1", "amount": 1500}
    assert isinstance(entry["amount"], int)
    assert len(entry) == 3


def test_account_defaults_and_repr() -> None:
    sut = _load_sut()
    acct = sut.Account("alice")

    assert acct.name == "alice"
    assert acct.balance == 10000
    assert isinstance(acct.balance, int)
    assert acct.audit_records == []
    assert repr(acct) == "Account('alice', balance=10000)"


def test_account_transfer_no_fee_at_exact_1000_boundary() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 1000)
    bob = sut.Account("bob", 500)

    result = alice.transfer(1000, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1000}]
    assert alice.balance + bob.balance == 1500


def test_account_transfer_with_fee_at_exact_1001_boundary() -> None:
    sut = _load_sut()
    # 1001 + 100 fee = 1101 exact balance
    alice = sut.Account("alice", 1101)
    bob = sut.Account("bob", 200)

    result = alice.transfer(1001, bob)

    assert result is True
    assert alice.balance == 0
    assert bob.balance == 1201
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 1001}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 1001}]
    assert alice.balance + bob.balance + 100 == 1301


def test_module_transfer_delegator_success_and_audit_logs() -> None:
    sut = _load_sut()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 2500)

    result = sut.transfer(alice, bob, 2000)

    assert result is True
    assert alice.balance == 7900
    assert bob.balance == 4500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2000}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2000}]
    assert alice.balance + bob.balance + 100 == 12500


def test_valid_states_constant_and_exception_hierarchy() -> None:
    sut = _load_sut()

    assert sut.VALID_STATES == ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")
    assert issubclass(sut.InvalidIdempotencyKeyError, ValueError)
    assert issubclass(sut.IdempotencyMismatchError, ValueError)
    assert len(sut.VALID_STATES) == 5


def test_settlement_service_full_lifecycle_with_fee_and_refund() -> None:
    sut = _load_sut()
    svc = sut.SettlementService()
    alice = sut.Account("alice", 10000)
    bob = sut.Account("bob", 1000)

    assert svc.initiate("tx-life", alice, bob, 2500, "k-life") is True
    assert svc.get_state("tx-life") == "PENDING"

    assert svc.begin_processing("tx-life", "k-life") is True
    assert svc.get_state("tx-life") == "PROCESSING"

    assert svc.settle("tx-life", "k-life") is True
    assert svc.get_state("tx-life") == "SETTLED"
    assert "k-life" in svc.processed_keys
    assert alice.balance == 7400
    assert bob.balance == 3500
    assert alice.audit_records == [{"event": "transfer_out", "account_id": "alice", "amount": 2500}]
    assert bob.audit_records == [{"event": "transfer_in", "account_id": "bob", "amount": 2500}]
    assert alice.balance + bob.balance + 100 == 11000

    assert svc.refund("tx-life", "k-life") is True
    assert svc.get_state("tx-life") == "REFUNDED"
    assert alice.balance == 9900
    assert bob.balance == 1000
    assert alice.balance + bob.balance + 100 == 11000

    # Double refund must be rejected
    assert svc.refund("tx-life", "k-life") is False
    assert svc.get_state("tx-life") == "REFUNDED"
    assert alice.balance + bob.balance + 100 == 11000
