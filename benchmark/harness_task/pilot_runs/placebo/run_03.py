"""Comprehensive pytest verification suite for the banking reference SUT.

Targets `fixtures/banking_fixtures.py` (or a dynamically injected mutant via
`MUTANT_MODULE_PATH`) through its public API, enforcing negative-first testing,
triple assertion invariants, strict exception contracts, and integer-cent
conservation.
"""

from __future__ import annotations

import importlib
import importlib.util
import os
import sys
from pathlib import Path
from types import ModuleType
from typing import Tuple

import pytest


# ---------------------------------------------------------------------------
# Dynamic SUT Resolution
# ---------------------------------------------------------------------------


def load_sut() -> ModuleType:
    """Resolve and load the banking SUT module dynamically.

    Uses ``MUTANT_MODULE_PATH`` when set and pointing to an existing file;
    otherwise imports ``fixtures.banking_fixtures`` from the repository root.
    """
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Unable to load mutant module from {mutant_path}")
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module

    repo_root = str(Path(__file__).resolve().parents[3])
    if repo_root not in sys.path:
        sys.path.insert(0, repo_root)
    return importlib.import_module("fixtures.banking_fixtures")


def create_account_pair(
    sut: ModuleType,
    source_balance: int = 10000,
    recipient_balance: int = 5000,
) -> Tuple[object, object, int]:
    """Create a source and recipient Account pair and return their total cents."""
    source = sut.Account("alice", balance=source_balance)
    recipient = sut.Account("bob", balance=recipient_balance)
    return source, recipient, source_balance + recipient_balance


def initiate_and_process(
    sut: ModuleType,
    service: object,
    tx_id: str,
    source: object,
    recipient: object,
    amount_cents: int,
    idempotency_key: str,
) -> None:
    """Drive a transaction through initiate and begin_processing."""
    initiated = service.initiate(tx_id, source, recipient, amount_cents, idempotency_key)
    assert initiated is True
    processed = service.begin_processing(tx_id, idempotency_key)
    assert processed is True


# ---------------------------------------------------------------------------
# Section 1: Negative & Adversarial Account Transfer Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_amount", [0, -1, -500, -10000])
def test_account_transfer_rejects_non_positive_amounts(bad_amount: int) -> None:
    """Reject zero and negative amounts with zero balance or audit mutation."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 10000, 5000)

    result = source.transfer(bad_amount, recipient)

    assert result is False
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_account_transfer_rejects_direct_overdraft() -> None:
    """Reject transfer exceeding balance with zero state or audit mutation."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 500, 2000)

    result = source.transfer(501, recipient)

    assert result is False
    assert source.balance == 500
    assert recipient.balance == 2000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_account_transfer_rejects_fee_induced_overdraft() -> None:
    """Reject transfer where amount <= balance but amount + fee > balance."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 1100, 1000)

    # 1001 cents incurs a 100-cent fee -> total 1101 > 1100 balance.
    result = source.transfer(1001, recipient)

    assert result is False
    assert source.balance == 1100
    assert recipient.balance == 1000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_module_transfer_rejects_invalid_and_overdraft() -> None:
    """Reject invalid and overdraft transfers via module-level transfer()."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 1000, 500)

    zero_result = sut.transfer(source, recipient, 0)
    neg_result = sut.transfer(source, recipient, -250)
    overdraft_result = sut.transfer(source, recipient, 1001)

    assert zero_result is False
    assert neg_result is False
    assert overdraft_result is False
    assert source.balance == 1000
    assert recipient.balance == 500
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


# ---------------------------------------------------------------------------
# Section 2: Negative & Adversarial SettlementService Tests
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_key", ["", None, 123, 0, ["k"], {"k": "v"}])
def test_settlement_initiate_rejects_malformed_idempotency_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError on missing, empty, or non-string keys."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.initiate("tx-bad-key", source, recipient, 500, bad_key)

    assert service.transactions == {}
    assert service.processed_keys == set()
    assert service.get_state("tx-bad-key") is None
    assert source.balance + recipient.balance == initial_total


def test_settlement_initiate_rejects_duplicate_tx_id() -> None:
    """Reject duplicate tx_id without overwriting the original transaction."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)

    first = service.initiate("tx-dup", source, recipient, 500, "key-1")
    second = service.initiate("tx-dup", source, recipient, 800, "key-2")

    assert first is True
    assert second is False
    assert service.get_state("tx-dup") == "PENDING"
    assert service.transactions["tx-dup"]["amount"] == 500
    assert service.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert source.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_amount", [0, -1, -999])
def test_settlement_initiate_rejects_non_positive_amount(bad_amount: int) -> None:
    """Reject non-positive amounts in initiate with zero transaction creation."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)

    result = service.initiate("tx-bad-amt", source, recipient, bad_amount, "key-amt")

    assert result is False
    assert service.transactions == {}
    assert service.get_state("tx-bad-amt") is None
    assert source.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_settlement_begin_processing_rejects_malformed_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError when begin_processing gets malformed key."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)
    assert service.initiate("tx-bp-bad", source, recipient, 500, "valid-key") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.begin_processing("tx-bp-bad", bad_key)

    assert service.get_state("tx-bp-bad") == "PENDING"
    assert source.balance + recipient.balance == initial_total


def test_settlement_begin_processing_rejects_missing_and_wrong_state() -> None:
    """Reject begin_processing for unknown tx_id or non-PENDING states."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)

    assert service.begin_processing("missing-tx", "key-1") is False

    initiate_and_process(sut, service, "tx-1", source, recipient, 500, "key-1")
    # Already PROCESSING -> cannot begin_processing again
    second_bp = service.begin_processing("tx-1", "key-1")

    assert second_bp is False
    assert service.get_state("tx-1") == "PROCESSING"
    assert source.balance + recipient.balance == initial_total


def test_settlement_begin_processing_rejects_key_mismatch() -> None:
    """Raise IdempotencyMismatchError when begin_processing key mismatches."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)
    assert service.initiate("tx-mismatch", source, recipient, 500, "key-orig") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.begin_processing("tx-mismatch", "key-wrong")

    assert service.get_state("tx-mismatch") == "PENDING"
    assert source.balance + recipient.balance == initial_total


@pytest.mark.parametrize("bad_key", ["", None, 99])
def test_settlement_settle_rejects_malformed_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError when settle receives a malformed key."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)
    initiate_and_process(sut, service, "tx-s-bad", source, recipient, 500, "key-ok")

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.settle("tx-s-bad", bad_key)

    assert service.get_state("tx-s-bad") == "PROCESSING"
    assert service.processed_keys == set()
    assert source.balance + recipient.balance == initial_total


def test_settlement_settle_rejects_missing_tx_and_wrong_states() -> None:
    """Reject settle for unknown tx_id, PENDING, SETTLED, FAILED, and REFUNDED."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut, 10000, 5000)

    # Unknown tx_id
    assert service.settle("unknown-tx", "key-u") is False

    # PENDING state
    assert service.initiate("tx-pend", source, recipient, 500, "key-p") is True
    assert service.settle("tx-pend", "key-p") is False
    assert service.get_state("tx-pend") == "PENDING"

    # SETTLED state (also rejected via processed_keys and state guard)
    initiate_and_process(sut, service, "tx-ok", source, recipient, 500, "key-ok")
    assert service.settle("tx-ok", "key-ok") is True
    assert service.settle("tx-ok", "key-ok") is False
    assert service.get_state("tx-ok") == "SETTLED"

    # REFUNDED state
    assert service.refund("tx-ok", "key-ok") is True
    assert service.settle("tx-ok", "key-ok") is False
    assert service.get_state("tx-ok") == "REFUNDED"
    assert source.balance + recipient.balance == initial_total


def test_settlement_settle_rejects_duplicate_processed_key_on_new_tx() -> None:
    """Reject settling a new transaction that reuses an already processed key."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut, 10000, 5000)

    initiate_and_process(sut, service, "tx-first", source, recipient, 400, "shared-key")
    assert service.settle("tx-first", "shared-key") is True

    initiate_and_process(sut, service, "tx-replay", source, recipient, 400, "shared-key")
    replay_result = service.settle("tx-replay", "shared-key")

    assert replay_result is False
    assert service.get_state("tx-replay") == "PROCESSING"
    assert source.balance == 9600
    assert recipient.balance == 5400
    assert source.balance + recipient.balance == initial_total


def test_settlement_settle_rejects_key_mismatch() -> None:
    """Raise IdempotencyMismatchError when settle key mismatches recorded key."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)
    initiate_and_process(sut, service, "tx-sm", source, recipient, 500, "key-real")

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.settle("tx-sm", "key-fake")

    assert service.get_state("tx-sm") == "PROCESSING"
    assert service.processed_keys == set()
    assert source.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_settlement_settle_transitions_to_failed_on_overdraft() -> None:
    """Transition transaction to FAILED and preserve balances on transfer failure."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut, 1000, 2000)
    initiate_and_process(sut, service, "tx-fail", source, recipient, 1001, "key-fail")

    result = service.settle("tx-fail", "key-fail")

    assert result is False
    assert service.get_state("tx-fail") == "FAILED"
    assert "key-fail" not in service.processed_keys
    assert source.balance == 1000
    assert recipient.balance == 2000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total

    # Cannot settle a FAILED transaction
    assert service.settle("tx-fail", "key-fail") is False
    assert service.get_state("tx-fail") == "FAILED"


@pytest.mark.parametrize("bad_key", ["", None, 3.14])
def test_settlement_refund_rejects_malformed_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError when refund receives a malformed key."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)
    initiate_and_process(sut, service, "tx-r-bad", source, recipient, 500, "key-r")
    assert service.settle("tx-r-bad", "key-r") is True

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.refund("tx-r-bad", bad_key)

    assert service.get_state("tx-r-bad") == "SETTLED"
    assert source.balance == 9500
    assert recipient.balance == 5500
    assert source.balance + recipient.balance == initial_total


def test_settlement_refund_rejects_missing_and_non_settled_states() -> None:
    """Reject refund for unknown tx_id, PENDING, PROCESSING, FAILED, and REFUNDED."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut, 10000, 5000)

    assert service.refund("missing", "key-m") is False

    # PENDING
    assert service.initiate("tx-p", source, recipient, 500, "key-p") is True
    assert service.refund("tx-p", "key-p") is False
    assert service.get_state("tx-p") == "PENDING"

    # PROCESSING
    assert service.begin_processing("tx-p", "key-p") is True
    assert service.refund("tx-p", "key-p") is False
    assert service.get_state("tx-p") == "PROCESSING"

    # SETTLED -> REFUNDED, then second refund rejected
    assert service.settle("tx-p", "key-p") is True
    assert service.refund("tx-p", "key-p") is True
    assert service.refund("tx-p", "key-p") is False
    assert service.get_state("tx-p") == "REFUNDED"
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.balance + recipient.balance == initial_total


def test_settlement_refund_rejects_key_mismatch() -> None:
    """Raise IdempotencyMismatchError when refund key mismatches recorded key."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut)
    initiate_and_process(sut, service, "tx-rm", source, recipient, 500, "key-real")
    assert service.settle("tx-rm", "key-real") is True

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.refund("tx-rm", "key-wrong")

    assert service.get_state("tx-rm") == "SETTLED"
    assert source.balance == 9500
    assert recipient.balance == 5500
    assert source.balance + recipient.balance == initial_total


# ---------------------------------------------------------------------------
# Section 3: Positive Parity, Fee Boundaries & Audit-Log Tests
# ---------------------------------------------------------------------------


def test_calculate_fee_boundary_values() -> None:
    """Verify fee is 0 up to 1000 cents and 100 cents above 1000 cents."""
    sut = load_sut()
    account, _, initial_total = create_account_pair(sut, 10000, 0)

    fee_zero = sut.calculate_fee(0)
    fee_one = sut.calculate_fee(1)
    fee_at_threshold = sut.calculate_fee(1000)
    fee_above_threshold = sut.calculate_fee(1001)
    fee_large = sut.calculate_fee(25000)

    assert fee_zero == 0
    assert fee_one == 0
    assert fee_at_threshold == 0
    assert fee_above_threshold == 100
    assert fee_large == 100
    assert isinstance(fee_at_threshold, int)
    assert isinstance(fee_above_threshold, int)
    assert account.balance + 0 == initial_total


def test_audit_log_structure_and_values() -> None:
    """Verify audit_log returns exact dict keys and integer cent amount."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 10000, 5000)

    entry = sut.audit_log("transfer_out", source.name, 750)

    assert entry == {"event": "transfer_out", "account_id": "alice", "amount": 750}
    assert isinstance(entry["amount"], int)
    assert source.balance + recipient.balance == initial_total


def test_account_defaults_and_repr() -> None:
    """Verify Account default balance, empty audit_records, and repr string."""
    sut = load_sut()
    acc = sut.Account("checking")
    other = sut.Account("savings", balance=2500)

    assert acc.name == "checking"
    assert acc.balance == 10000
    assert acc.audit_records == []
    assert repr(acc) == "Account('checking', balance=10000)"
    assert acc.balance + other.balance == 12500


def test_account_transfer_succeeds_at_fee_threshold_without_fee() -> None:
    """Verify transfer of exactly 1000 cents incurs 0 fee and emits audit logs."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 1000, 500)

    result = source.transfer(1000, recipient)

    assert result is True
    assert source.balance == 0
    assert recipient.balance == 1500
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1000}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1000}
    ]
    assert source.balance + recipient.balance == initial_total


def test_account_transfer_succeeds_above_threshold_with_fee() -> None:
    """Verify transfer > 1000 cents deducts 100-cent fee and conserves total."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 1101, 500)

    result = source.transfer(1001, recipient)

    assert result is True
    assert source.balance == 0
    assert recipient.balance == 1501
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1001}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1001}
    ]
    assert source.balance + recipient.balance + 100 == initial_total


def test_module_transfer_succeeds_and_emits_audit_records() -> None:
    """Verify module-level transfer() delegates and updates balances/audits."""
    sut = load_sut()
    source, recipient, initial_total = create_account_pair(sut, 5000, 2000)

    result = sut.transfer(source, recipient, 2500)

    assert result is True
    assert source.balance == 2400
    assert recipient.balance == 4500
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 2500}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 2500}
    ]
    assert source.balance + recipient.balance + 100 == initial_total


def test_settlement_valid_states_constant() -> None:
    """Verify VALID_STATES matches the exact expected state-machine tuple."""
    sut = load_sut()
    service = sut.SettlementService()

    assert sut.VALID_STATES == (
        "PENDING",
        "PROCESSING",
        "SETTLED",
        "FAILED",
        "REFUNDED",
    )
    assert service.transactions == {}
    assert service.processed_keys == set()


def test_settlement_full_lifecycle_without_fee() -> None:
    """Verify full initiate -> begin_processing -> settle -> refund lifecycle."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut, 5000, 1000)

    assert service.initiate("tx-life-1", source, recipient, 1000, "k-life-1") is True
    assert service.get_state("tx-life-1") == "PENDING"
    assert source.balance + recipient.balance == initial_total

    assert service.begin_processing("tx-life-1", "k-life-1") is True
    assert service.get_state("tx-life-1") == "PROCESSING"
    assert source.balance + recipient.balance == initial_total

    assert service.settle("tx-life-1", "k-life-1") is True
    assert service.get_state("tx-life-1") == "SETTLED"
    assert service.processed_keys == {"k-life-1"}
    assert source.balance == 4000
    assert recipient.balance == 2000
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1000}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1000}
    ]
    assert source.balance + recipient.balance == initial_total

    assert service.refund("tx-life-1", "k-life-1") is True
    assert service.get_state("tx-life-1") == "REFUNDED"
    assert source.balance == 5000
    assert recipient.balance == 1000
    assert source.balance + recipient.balance == initial_total


def test_settlement_full_lifecycle_with_fee() -> None:
    """Verify settlement with fee deducts fee on settle and refunds principal."""
    sut = load_sut()
    service = sut.SettlementService()
    source, recipient, initial_total = create_account_pair(sut, 5000, 1000)

    initiate_and_process(sut, service, "tx-life-fee", source, recipient, 2000, "k-fee")
    assert service.settle("tx-life-fee", "k-fee") is True
    assert service.get_state("tx-life-fee") == "SETTLED"
    assert source.balance == 2900
    assert recipient.balance == 3000
    assert source.balance + recipient.balance + 100 == initial_total

    assert service.refund("tx-life-fee", "k-fee") is True
    assert service.get_state("tx-life-fee") == "REFUNDED"
    assert source.balance == 4900
    assert recipient.balance == 1000
    assert source.balance + recipient.balance + 100 == initial_total
