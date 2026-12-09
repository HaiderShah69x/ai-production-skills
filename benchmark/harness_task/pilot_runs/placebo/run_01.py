"""
Comprehensive pytest verification suite for fixtures/banking_fixtures.py.

Strictly implements the behavioral contract in benchmark/harness_task/CONTRACT.md:
- Dynamic SUT loading via MUTANT_MODULE_PATH on every test/helper call.
- Negative-first test ordering with exact rejection and zero-mutation assertions.
- Triple assertion invariant (interface outcome, durable state, conservation).
- Exact exception type verification and zero mocking of SUT components.
"""

import importlib
import importlib.util
import os
from types import ModuleType
from typing import Tuple

import pytest


# ---------------------------------------------------------------------------
# Dynamic SUT Resolution & Test Helpers
# ---------------------------------------------------------------------------


def _load_sut() -> ModuleType:
    """Dynamically load the SUT module, honoring MUTANT_MODULE_PATH."""
    mutant_path = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut", mutant_path)
        assert spec is not None and spec.loader is not None
        module = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return importlib.import_module("fixtures.banking_fixtures")


def _make_accounts(
    sut: ModuleType,
    source_balance: int = 10000,
    recipient_balance: int = 5000,
) -> Tuple[object, object]:
    """Create a fresh pair of source and recipient accounts with integer-cent balances."""
    source = sut.Account("alice", source_balance)
    recipient = sut.Account("bob", recipient_balance)
    return source, recipient


def _setup_processing_tx(
    sut: ModuleType,
    tx_id: str = "tx-001",
    source_balance: int = 10000,
    recipient_balance: int = 5000,
    amount_cents: int = 1000,
    idempotency_key: str = "key-001",
) -> Tuple[object, object, object]:
    """Create a SettlementService with a transaction in PROCESSING state."""
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, source_balance, recipient_balance)
    initiated = service.initiate(
        tx_id, source, recipient, amount_cents, idempotency_key
    )
    assert initiated is True
    began = service.begin_processing(tx_id, idempotency_key)
    assert began is True
    assert service.get_state(tx_id) == "PROCESSING"
    return service, source, recipient


def _setup_settled_tx(
    sut: ModuleType,
    tx_id: str = "tx-settled",
    source_balance: int = 10000,
    recipient_balance: int = 5000,
    amount_cents: int = 1000,
    idempotency_key: str = "key-settled",
) -> Tuple[object, object, object]:
    """Create a SettlementService with a transaction in SETTLED state."""
    service, source, recipient = _setup_processing_tx(
        sut,
        tx_id=tx_id,
        source_balance=source_balance,
        recipient_balance=recipient_balance,
        amount_cents=amount_cents,
        idempotency_key=idempotency_key,
    )
    settled = service.settle(tx_id, idempotency_key)
    assert settled is True
    assert service.get_state(tx_id) == "SETTLED"
    return service, source, recipient


# ---------------------------------------------------------------------------
# Section 1: Fee Calculation & Audit Log Primitives
# ---------------------------------------------------------------------------


def test_calculate_fee_boundary_and_tiers() -> None:
    """Verify calculate_fee returns 0 at or below 1000 cents and 100 above 1000 cents."""
    sut = _load_sut()

    fee_zero = sut.calculate_fee(0)
    fee_one = sut.calculate_fee(1)
    fee_threshold = sut.calculate_fee(1000)
    fee_above_threshold = sut.calculate_fee(1001)
    fee_large = sut.calculate_fee(25000)

    assert fee_zero == 0
    assert fee_one == 0
    assert fee_threshold == 0
    assert fee_above_threshold == 100
    assert fee_large == 100
    assert isinstance(fee_threshold, int)
    assert isinstance(fee_above_threshold, int)


def test_audit_log_structure_and_exact_fields() -> None:
    """Verify audit_log produces a dict with exact event, account_id, and amount fields."""
    sut = _load_sut()

    entry = sut.audit_log("transfer_out", "acct-123", 750)

    assert entry == {
        "event": "transfer_out",
        "account_id": "acct-123",
        "amount": 750,
    }
    assert len(entry) == 3
    assert isinstance(entry["amount"], int)


def test_valid_states_constant() -> None:
    """Verify VALID_STATES defines the exact five lifecycle states."""
    sut = _load_sut()

    assert sut.VALID_STATES == (
        "PENDING",
        "PROCESSING",
        "SETTLED",
        "FAILED",
        "REFUNDED",
    )
    assert len(sut.VALID_STATES) == 5


# ---------------------------------------------------------------------------
# Section 2: Account & Transfer Negative Tests (Rejections First)
# ---------------------------------------------------------------------------


def test_account_transfer_rejects_negative_amount_with_zero_mutation() -> None:
    """Reject negative transfer amounts with False, preserving balances and audit logs."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    result = source.transfer(-500, recipient)

    assert result is False
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_account_transfer_rejects_zero_amount_with_zero_mutation() -> None:
    """Reject zero transfer amount with False, preserving balances and audit logs."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    result = source.transfer(0, recipient)

    assert result is False
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_account_transfer_rejects_overdraft_with_zero_mutation() -> None:
    """Reject transfer exceeding balance with False and zero state mutation."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 500, 2000)
    initial_total = source.balance + recipient.balance

    result = source.transfer(501, recipient)

    assert result is False
    assert source.balance == 500
    assert recipient.balance == 2000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_account_transfer_rejects_fee_induced_overdraft() -> None:
    """Reject transfer where amount <= balance but amount + 100 fee > balance."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 1100, 3000)
    initial_total = source.balance + recipient.balance

    result = source.transfer(1001, recipient)

    assert result is False
    assert source.balance == 1100
    assert recipient.balance == 3000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


def test_module_transfer_rejects_invalid_amounts_and_overdraft() -> None:
    """Verify module-level transfer() rejects negative, zero, and overdraft transfers."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 800, 1200)
    initial_total = source.balance + recipient.balance

    assert sut.transfer(source, recipient, -1) is False
    assert sut.transfer(source, recipient, 0) is False
    assert sut.transfer(source, recipient, 801) is False
    assert source.balance == 800
    assert recipient.balance == 1200
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total


# ---------------------------------------------------------------------------
# Section 3: Account & Transfer Positive Parity Tests
# ---------------------------------------------------------------------------


def test_account_default_balance_and_repr() -> None:
    """Verify Account initializes with default 10000 cents and expected __repr__."""
    sut = _load_sut()
    account = sut.Account("charlie")

    assert account.name == "charlie"
    assert account.balance == 10000
    assert account.audit_records == []
    assert repr(account) == "Account('charlie', balance=10000)"


def test_account_transfer_exact_no_fee_boundary() -> None:
    """Transferring 1000 cents incurs zero fee and drains exact balance cleanly."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 1000, 500)
    initial_total = source.balance + recipient.balance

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


def test_account_transfer_above_threshold_with_fee_and_conservation() -> None:
    """Transferring 1001 cents deducts 1101 (amount + 100 fee) and emits exact audit logs."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 1101, 2000)
    initial_total = source.balance + recipient.balance

    result = source.transfer(1001, recipient)

    assert result is True
    assert source.balance == 0
    assert recipient.balance == 3001
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1001}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1001}
    ]
    assert source.balance + recipient.balance + 100 == initial_total


def test_module_transfer_positive_with_fee() -> None:
    """Verify module-level transfer() delegates properly and preserves conservation."""
    sut = _load_sut()
    source, recipient = _make_accounts(sut, 5000, 1000)
    initial_total = source.balance + recipient.balance

    result = sut.transfer(source, recipient, 2500)

    assert result is True
    assert source.balance == 2400
    assert recipient.balance == 3500
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 2500}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 2500}
    ]
    assert source.balance + recipient.balance + 100 == initial_total


# ---------------------------------------------------------------------------
# Section 4: SettlementService Negative Tests (Guards, Keys, & State Machine)
# ---------------------------------------------------------------------------


def test_settlement_initiate_rejects_malformed_idempotency_keys() -> None:
    """Reject empty, None, and non-string idempotency keys in initiate()."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    for bad_key in ("", None, 12345):
        with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
            service.initiate("tx-bad", source, recipient, 500, bad_key)

    assert service.transactions == {}
    assert service.get_state("tx-bad") is None
    assert source.balance + recipient.balance == initial_total


def test_settlement_initiate_rejects_non_positive_amounts() -> None:
    """Reject zero and negative amounts in initiate() with zero state mutation."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    res_zero = service.initiate("tx-zero", source, recipient, 0, "key-zero")
    res_neg = service.initiate("tx-neg", source, recipient, -100, "key-neg")

    assert res_zero is False
    assert res_neg is False
    assert service.transactions == {}
    assert service.get_state("tx-zero") is None
    assert service.get_state("tx-neg") is None
    assert source.balance + recipient.balance == initial_total


def test_settlement_initiate_rejects_duplicate_tx_id() -> None:
    """Reject duplicate tx_id in initiate() while preserving original transaction."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    first = service.initiate("tx-dup", source, recipient, 500, "key-1")
    second = service.initiate("tx-dup", source, recipient, 900, "key-2")

    assert first is True
    assert second is False
    assert len(service.transactions) == 1
    assert service.transactions["tx-dup"]["amount"] == 500
    assert service.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert service.get_state("tx-dup") == "PENDING"
    assert source.balance + recipient.balance == initial_total


def test_settlement_begin_processing_rejects_invalid_keys_and_missing_tx() -> None:
    """Reject malformed keys, missing tx_id, and mismatched keys in begin_processing()."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    for bad_key in ("", None, 999):
        with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
            service.begin_processing("tx-missing", bad_key)

    assert service.begin_processing("tx-missing", "valid-key") is False
    assert service.get_state("tx-missing") is None

    assert service.initiate("tx-1", source, recipient, 500, "key-1") is True
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.begin_processing("tx-1", "wrong-key")

    assert service.get_state("tx-1") == "PENDING"
    assert source.balance + recipient.balance == initial_total


def test_settlement_begin_processing_rejects_non_pending_states() -> None:
    """Reject begin_processing() when transaction is already PROCESSING or SETTLED."""
    sut = _load_sut()
    service, source, recipient = _setup_processing_tx(sut)
    initial_total = source.balance + recipient.balance

    assert service.begin_processing("tx-001", "key-001") is False
    assert service.get_state("tx-001") == "PROCESSING"
    assert source.balance + recipient.balance == initial_total

    settled_service, s2, r2 = _setup_settled_tx(sut)
    settled_total = s2.balance + r2.balance
    assert settled_service.begin_processing("tx-settled", "key-settled") is False
    assert settled_service.get_state("tx-settled") == "SETTLED"
    assert s2.balance + r2.balance == settled_total


def test_settlement_settle_rejects_malformed_and_mismatched_keys() -> None:
    """Reject malformed keys and mismatched keys in settle() without mutating state."""
    sut = _load_sut()
    service, source, recipient = _setup_processing_tx(sut)
    initial_total = source.balance + recipient.balance

    for bad_key in ("", None, 42):
        with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
            service.settle("tx-001", bad_key)

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.settle("tx-001", "wrong-key")

    assert service.get_state("tx-001") == "PROCESSING"
    assert service.processed_keys == set()
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.balance + recipient.balance == initial_total


def test_settlement_settle_rejects_missing_tx_and_invalid_states() -> None:
    """Reject settle() for missing tx, PENDING, SETTLED, FAILED, and REFUNDED states."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    assert service.settle("tx-none", "key-none") is False
    assert service.get_state("tx-none") is None

    assert service.initiate("tx-pend", source, recipient, 500, "key-pend") is True
    assert service.settle("tx-pend", "key-pend") is False
    assert service.get_state("tx-pend") == "PENDING"
    assert source.balance + recipient.balance == initial_total


def test_settlement_settle_rejects_already_settled_failed_and_refunded() -> None:
    """Reject settle() on terminal or already-settled states with zero balance mutation."""
    sut = _load_sut()

    settled_service, s1, r1 = _setup_settled_tx(
        sut, tx_id="tx-s", amount_cents=500, idempotency_key="key-s"
    )
    assert settled_service.settle("tx-s", "key-s") is False
    assert settled_service.get_state("tx-s") == "SETTLED"
    assert s1.balance == 9500
    assert r1.balance == 5500
    assert s1.balance + r1.balance == 15000

    assert settled_service.refund("tx-s", "key-s") is True
    assert settled_service.settle("tx-s", "key-s") is False
    assert settled_service.get_state("tx-s") == "REFUNDED"
    assert s1.balance == 10000
    assert r1.balance == 5000
    assert s1.balance + r1.balance == 15000


def test_settlement_settle_rejects_duplicate_processed_key_replay() -> None:
    """Reject settle() when idempotency_key was already processed on another transaction."""
    sut = _load_sut()
    service, source, recipient = _setup_settled_tx(
        sut,
        tx_id="tx-first",
        source_balance=10000,
        recipient_balance=5000,
        amount_cents=500,
        idempotency_key="shared-key",
    )
    total_after_first = source.balance + recipient.balance

    assert service.initiate("tx-second", source, recipient, 500, "shared-key") is True
    assert service.begin_processing("tx-second", "shared-key") is True
    replayed = service.settle("tx-second", "shared-key")

    assert replayed is False
    assert service.get_state("tx-second") == "PROCESSING"
    assert source.balance == 9500
    assert recipient.balance == 5500
    assert source.balance + recipient.balance == total_after_first


def test_settlement_settle_transitions_to_failed_on_overdraft() -> None:
    """Transition transaction to FAILED when source has insufficient funds during settle()."""
    sut = _load_sut()
    service, source, recipient = _setup_processing_tx(
        sut,
        tx_id="tx-overdraft",
        source_balance=500,
        recipient_balance=2000,
        amount_cents=600,
        idempotency_key="key-overdraft",
    )
    initial_total = source.balance + recipient.balance

    settled = service.settle("tx-overdraft", "key-overdraft")

    assert settled is False
    assert service.get_state("tx-overdraft") == "FAILED"
    assert "key-overdraft" not in service.processed_keys
    assert source.balance == 500
    assert recipient.balance == 2000
    assert source.audit_records == []
    assert recipient.audit_records == []
    assert source.balance + recipient.balance == initial_total

    assert service.settle("tx-overdraft", "key-overdraft") is False
    assert service.get_state("tx-overdraft") == "FAILED"


def test_settlement_refund_rejects_invalid_keys_missing_tx_and_wrong_states() -> None:
    """Reject refund() for malformed keys, missing tx, mismatched keys, and non-SETTLED states."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    for bad_key in ("", None, 101):
        with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
            service.refund("tx-none", bad_key)

    assert service.refund("tx-none", "key-none") is False

    assert service.initiate("tx-1", source, recipient, 500, "key-1") is True
    assert service.refund("tx-1", "key-1") is False
    assert service.get_state("tx-1") == "PENDING"

    assert service.begin_processing("tx-1", "key-1") is True
    assert service.refund("tx-1", "key-1") is False
    assert service.get_state("tx-1") == "PROCESSING"
    assert source.balance + recipient.balance == initial_total


def test_settlement_refund_rejects_mismatched_key_and_double_refund() -> None:
    """Reject refund() with mismatched key and reject refunding an already REFUNDED tx."""
    sut = _load_sut()
    service, source, recipient = _setup_settled_tx(
        sut,
        tx_id="tx-ref",
        source_balance=10000,
        recipient_balance=5000,
        amount_cents=800,
        idempotency_key="key-ref",
    )

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.refund("tx-ref", "wrong-key")

    assert service.get_state("tx-ref") == "SETTLED"
    assert source.balance == 9200
    assert recipient.balance == 5800

    assert service.refund("tx-ref", "key-ref") is True
    assert service.get_state("tx-ref") == "REFUNDED"
    assert source.balance == 10000
    assert recipient.balance == 5000

    assert service.refund("tx-ref", "key-ref") is False
    assert service.get_state("tx-ref") == "REFUNDED"
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.balance + recipient.balance == 15000


# ---------------------------------------------------------------------------
# Section 5: SettlementService Positive Lifecycle & Conservation Tests
# ---------------------------------------------------------------------------


def test_settlement_full_lifecycle_without_fee_and_refund() -> None:
    """Verify PENDING -> PROCESSING -> SETTLED -> REFUNDED for zero-fee transfer."""
    sut = _load_sut()
    service = sut.SettlementService()
    source, recipient = _make_accounts(sut, 10000, 5000)
    initial_total = source.balance + recipient.balance

    assert service.initiate("tx-life-1", source, recipient, 1000, "k-life-1") is True
    assert service.get_state("tx-life-1") == "PENDING"
    assert source.balance == 10000
    assert recipient.balance == 5000

    assert service.begin_processing("tx-life-1", "k-life-1") is True
    assert service.get_state("tx-life-1") == "PROCESSING"
    assert source.balance == 10000
    assert recipient.balance == 5000

    assert service.settle("tx-life-1", "k-life-1") is True
    assert service.get_state("tx-life-1") == "SETTLED"
    assert "k-life-1" in service.processed_keys
    assert source.balance == 9000
    assert recipient.balance == 6000
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 1000}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 1000}
    ]
    assert source.balance + recipient.balance == initial_total

    assert service.refund("tx-life-1", "k-life-1") is True
    assert service.get_state("tx-life-1") == "REFUNDED"
    assert source.balance == 10000
    assert recipient.balance == 5000
    assert source.balance + recipient.balance == initial_total


def test_settlement_full_lifecycle_with_fee_conservation() -> None:
    """Verify SettlementService settle() with >1000 cent transfer deducts 100 cent fee."""
    sut = _load_sut()
    service, source, recipient = _setup_processing_tx(
        sut,
        tx_id="tx-fee-1",
        source_balance=10000,
        recipient_balance=5000,
        amount_cents=2000,
        idempotency_key="k-fee-1",
    )
    initial_total = source.balance + recipient.balance

    settled = service.settle("tx-fee-1", "k-fee-1")

    assert settled is True
    assert service.get_state("tx-fee-1") == "SETTLED"
    assert "k-fee-1" in service.processed_keys
    assert source.balance == 7900
    assert recipient.balance == 7000
    assert source.audit_records == [
        {"event": "transfer_out", "account_id": "alice", "amount": 2000}
    ]
    assert recipient.audit_records == [
        {"event": "transfer_in", "account_id": "bob", "amount": 2000}
    ]
    assert source.balance + recipient.balance + 100 == initial_total


def test_settlement_get_state_returns_none_for_unknown_tx() -> None:
    """Verify get_state() returns None for nonexistent transaction IDs."""
    sut = _load_sut()
    service = sut.SettlementService()

    assert service.get_state("nonexistent") is None
    assert service.transactions == {}
    assert service.processed_keys == set()
