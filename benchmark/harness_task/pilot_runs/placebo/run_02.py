"""
Comprehensive pytest verification suite for fixtures/banking_fixtures.py.

Implements the behavioral invariants, dynamic mutant loading contract,
strict assertion contracts, and PEP 8 style guidelines defined in
benchmark/harness_task/CONTRACT.md.
"""

import importlib
import importlib.util
import os
from types import ModuleType
from typing import Dict, Tuple

import pytest


# ---------------------------------------------------------------------------
# Dynamic SUT Loader & Typed Helpers
# ---------------------------------------------------------------------------


def load_sut() -> ModuleType:
    """Dynamically load the SUT module, honoring MUTANT_MODULE_PATH if set."""
    mutant_path: str | None = os.environ.get("MUTANT_MODULE_PATH")
    if mutant_path and os.path.exists(mutant_path):
        spec = importlib.util.spec_from_file_location("banking_sut", mutant_path)
        if spec is None or spec.loader is None:
            raise ImportError(f"Failed to load module spec from {mutant_path}")
        module: ModuleType = importlib.util.module_from_spec(spec)
        spec.loader.exec_module(module)
        return module
    return importlib.import_module("fixtures.banking_fixtures")


def create_account_pair(
    sut: ModuleType,
    sender_balance: int = 10000,
    recipient_balance: int = 5000,
) -> Tuple[object, object, int]:
    """Create a sender and recipient Account pair and return their combined cents."""
    sender = sut.Account("alice", sender_balance)
    recipient = sut.Account("bob", recipient_balance)
    total_cents: int = sender_balance + recipient_balance
    return sender, recipient, total_cents


def expected_audit_entry(
    event: str,
    account_id: str,
    amount_cents: int,
) -> Dict[str, object]:
    """Build the exact expected audit log dictionary for an account event."""
    return {"event": event, "account_id": account_id, "amount": amount_cents}


def advance_to_processing(
    sut: ModuleType,
    service: object,
    tx_id: str,
    sender: object,
    recipient: object,
    amount_cents: int,
    idempotency_key: str,
) -> None:
    """Initiate a transaction and transition it to PROCESSING state."""
    initiated: bool = service.initiate(
        tx_id, sender, recipient, amount_cents, idempotency_key
    )
    assert initiated is True
    assert service.get_state(tx_id) == "PENDING"
    began: bool = service.begin_processing(tx_id, idempotency_key)
    assert began is True
    assert service.get_state(tx_id) == "PROCESSING"


def advance_to_settled(
    sut: ModuleType,
    service: object,
    tx_id: str,
    sender: object,
    recipient: object,
    amount_cents: int,
    idempotency_key: str,
) -> None:
    """Initiate, process, and settle a transaction."""
    advance_to_processing(
        sut, service, tx_id, sender, recipient, amount_cents, idempotency_key
    )
    settled: bool = service.settle(tx_id, idempotency_key)
    assert settled is True
    assert service.get_state(tx_id) == "SETTLED"


# ---------------------------------------------------------------------------
# Section 1: Negative & Adversarial Tests — Account & Transfer Validation
# ---------------------------------------------------------------------------


def test_transfer_rejects_zero_amount() -> None:
    """Reject a zero-cent transfer with False and zero state or audit mutation."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    result: bool = sender.transfer(0, recipient)

    assert result is False
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == total_cents


def test_transfer_rejects_negative_amount() -> None:
    """Reject a negative transfer amount with False and preserve all balances."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    result: bool = sender.transfer(-500, recipient)

    assert result is False
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == total_cents


def test_transfer_rejects_direct_overdraft() -> None:
    """Reject a transfer exceeding sender balance with False and zero side effects."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 500, 2000)

    result: bool = sender.transfer(501, recipient)

    assert result is False
    assert sender.balance == 500
    assert recipient.balance == 2000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == total_cents


def test_transfer_rejects_overdraft_caused_by_fee() -> None:
    """Reject a transfer where amount fits balance but amount + 100 fee exceeds it."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 1100, 2000)

    result: bool = sender.transfer(1001, recipient)

    assert result is False
    assert sender.balance == 1100
    assert recipient.balance == 2000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == total_cents


def test_module_transfer_rejects_invalid_amount() -> None:
    """Verify module-level transfer() rejects non-positive amounts without mutation."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 4000, 1000)

    result: bool = sut.transfer(sender, recipient, -1)

    assert result is False
    assert sender.balance == 4000
    assert recipient.balance == 1000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == total_cents


# ---------------------------------------------------------------------------
# Section 2: Negative & Adversarial Tests — Settlement Idempotency & Guards
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("bad_key", ["", None, 12345])
def test_initiate_rejects_malformed_idempotency_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError on empty, None, or non-string keys."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.initiate("tx-bad-key", sender, recipient, 500, bad_key)

    assert service.get_state("tx-bad-key") is None
    assert service.transactions == {}
    assert service.processed_keys == set()
    assert sender.balance + recipient.balance == total_cents


@pytest.mark.parametrize("bad_amount", [0, -1, -2500])
def test_initiate_rejects_non_positive_amount(bad_amount: int) -> None:
    """Reject zero and negative amounts in initiate() with False and no stored tx."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    result: bool = service.initiate(
        "tx-bad-amt", sender, recipient, bad_amount, "key-bad-amt"
    )

    assert result is False
    assert service.get_state("tx-bad-amt") is None
    assert "tx-bad-amt" not in service.transactions
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance == total_cents


def test_initiate_rejects_duplicate_tx_id() -> None:
    """Reject duplicate tx_id in initiate() while preserving original transaction."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    first: bool = service.initiate("tx-dup", sender, recipient, 500, "key-1")
    second: bool = service.initiate("tx-dup", sender, recipient, 900, "key-2")

    assert first is True
    assert second is False
    assert service.get_state("tx-dup") == "PENDING"
    assert service.transactions["tx-dup"]["amount"] == 500
    assert service.transactions["tx-dup"]["idempotency_key"] == "key-1"
    assert sender.balance + recipient.balance == total_cents


@pytest.mark.parametrize("bad_key", ["", None, 42])
def test_begin_processing_rejects_malformed_idempotency_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError in begin_processing() for malformed keys."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    service.initiate("tx-proc-bad", sender, recipient, 500, "valid-key")

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.begin_processing("tx-proc-bad", bad_key)

    assert service.get_state("tx-proc-bad") == "PENDING"
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance == total_cents


def test_begin_processing_rejects_missing_tx_and_mismatched_key() -> None:
    """Return False for missing tx_id and raise IdempotencyMismatchError on mismatch."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    service.initiate("tx-proc-1", sender, recipient, 500, "key-alpha")

    missing_result: bool = service.begin_processing("tx-unknown", "key-alpha")
    assert missing_result is False
    assert service.get_state("tx-unknown") is None

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.begin_processing("tx-proc-1", "key-beta")

    assert service.get_state("tx-proc-1") == "PENDING"
    assert sender.balance + recipient.balance == total_cents


def test_begin_processing_rejects_non_pending_state() -> None:
    """Reject begin_processing() when transaction is already PROCESSING."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    advance_to_processing(
        sut, service, "tx-already-proc", sender, recipient, 500, "key-proc"
    )

    second_begin: bool = service.begin_processing("tx-already-proc", "key-proc")

    assert second_begin is False
    assert service.get_state("tx-already-proc") == "PROCESSING"
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance == total_cents


@pytest.mark.parametrize("bad_key", ["", None, 999])
def test_settle_rejects_malformed_idempotency_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError in settle() for empty, None, or int keys."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    advance_to_processing(
        sut, service, "tx-settle-bad", sender, recipient, 500, "key-settle"
    )

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.settle("tx-settle-bad", bad_key)

    assert service.get_state("tx-settle-bad") == "PROCESSING"
    assert service.processed_keys == set()
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance == total_cents


def test_settle_rejects_pending_and_missing_transactions() -> None:
    """Reject settle() on missing tx_id or PENDING transaction without mutating state."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    service.initiate("tx-pending-only", sender, recipient, 500, "key-p")

    missing_res: bool = service.settle("tx-missing", "key-p")
    pending_res: bool = service.settle("tx-pending-only", "key-p")

    assert missing_res is False
    assert pending_res is False
    assert service.get_state("tx-pending-only") == "PENDING"
    assert service.processed_keys == set()
    assert sender.audit_records == []
    assert sender.balance + recipient.balance == total_cents


def test_settle_rejects_mismatched_key_on_processing_tx() -> None:
    """Raise IdempotencyMismatchError when settle() receives a mismatched key."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    advance_to_processing(
        sut, service, "tx-mismatch", sender, recipient, 500, "key-real"
    )

    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.settle("tx-mismatch", "key-wrong")

    assert service.get_state("tx-mismatch") == "PROCESSING"
    assert service.processed_keys == set()
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance == total_cents


def test_settle_rejects_duplicate_replay_and_processed_key_reuse() -> None:
    """Reject both re-settling a SETTLED tx and reusing a processed idempotency key."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    advance_to_settled(
        sut, service, "tx-first", sender, recipient, 500, "shared-key"
    )

    replay_res: bool = service.settle("tx-first", "shared-key")
    assert replay_res is False
    assert service.get_state("tx-first") == "SETTLED"

    advance_to_processing(
        sut, service, "tx-second", sender, recipient, 300, "shared-key"
    )
    reuse_res: bool = service.settle("tx-second", "shared-key")

    assert reuse_res is False
    assert service.get_state("tx-second") == "PROCESSING"
    assert sender.balance == 9500
    assert recipient.balance == 5500
    assert sender.balance + recipient.balance == total_cents


def test_settle_transitions_to_failed_on_insufficient_funds() -> None:
    """Transition tx to FAILED and return False when underlying transfer fails."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 1000, 5000)
    advance_to_processing(
        sut, service, "tx-nsf", sender, recipient, 1001, "key-nsf"
    )

    result: bool = service.settle("tx-nsf", "key-nsf")

    assert result is False
    assert service.get_state("tx-nsf") == "FAILED"
    assert "key-nsf" not in service.processed_keys
    assert sender.balance == 1000
    assert recipient.balance == 5000
    assert sender.audit_records == []
    assert recipient.audit_records == []
    assert sender.balance + recipient.balance == total_cents

    retry_failed: bool = service.settle("tx-nsf", "key-nsf")
    assert retry_failed is False
    assert service.get_state("tx-nsf") == "FAILED"


@pytest.mark.parametrize("bad_key", ["", None, 777])
def test_refund_rejects_malformed_idempotency_key(bad_key: object) -> None:
    """Raise InvalidIdempotencyKeyError in refund() for malformed keys."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    advance_to_settled(
        sut, service, "tx-ref-bad", sender, recipient, 500, "key-ref"
    )

    with pytest.raises(sut.InvalidIdempotencyKeyError, match="Malformed key"):
        service.refund("tx-ref-bad", bad_key)

    assert service.get_state("tx-ref-bad") == "SETTLED"
    assert sender.balance == 9500
    assert recipient.balance == 5500
    assert sender.balance + recipient.balance == total_cents


def test_refund_rejects_non_settled_states_and_mismatched_key() -> None:
    """Reject refund() on missing, PENDING, PROCESSING, FAILED, and mismatched key."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    assert service.refund("tx-none", "key-x") is False

    service.initiate("tx-pend", sender, recipient, 500, "key-pend")
    assert service.refund("tx-pend", "key-pend") is False
    assert service.get_state("tx-pend") == "PENDING"

    advance_to_processing(
        sut, service, "tx-proc", sender, recipient, 500, "key-proc"
    )
    assert service.refund("tx-proc", "key-proc") is False
    assert service.get_state("tx-proc") == "PROCESSING"

    advance_to_settled(
        sut, service, "tx-settled", sender, recipient, 500, "key-settled"
    )
    with pytest.raises(sut.IdempotencyMismatchError, match="Key mismatch"):
        service.refund("tx-settled", "key-wrong")

    assert service.get_state("tx-settled") == "SETTLED"
    assert sender.balance == 9500
    assert recipient.balance == 5500
    assert sender.balance + recipient.balance == total_cents


def test_settle_rejects_refunded_transaction() -> None:
    """Reject settle() when a transaction is already in REFUNDED state."""
    sut = load_sut()
    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)
    advance_to_settled(
        sut, service, "tx-ref-done", sender, recipient, 500, "key-ref-1"
    )
    assert service.refund("tx-ref-done", "key-ref-1") is True
    assert service.get_state("tx-ref-done") == "REFUNDED"

    # Remove key from processed_keys to verify the state guard itself blocks REFUNDED
    service.processed_keys.clear()
    res: bool = service.settle("tx-ref-done", "key-ref-1")

    assert res is False
    assert service.get_state("tx-ref-done") == "REFUNDED"
    assert sender.balance == 10000
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance == total_cents


# ---------------------------------------------------------------------------
# Section 3: Positive Parity — Fee, Audit Log, and Transfer Happy Paths
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("amount_cents", "expected_fee"),
    [
        (0, 0),
        (1, 0),
        (1000, 0),
        (1001, 100),
        (5000, 100),
    ],
)
def test_calculate_fee_exact_boundaries(
    amount_cents: int, expected_fee: int
) -> None:
    """Verify calculate_fee() returns 0 for <= 1000 cents and 100 for > 1000 cents."""
    sut = load_sut()
    fee: int = sut.calculate_fee(amount_cents)

    assert type(fee) is int
    assert fee == expected_fee
    assert amount_cents + fee == amount_cents + expected_fee


def test_audit_log_returns_exact_structure() -> None:
    """Verify audit_log() returns exact dict structure with integer cents."""
    sut = load_sut()
    entry: Dict[str, object] = sut.audit_log("transfer_out", "alice", 1500)

    assert entry == {"event": "transfer_out", "account_id": "alice", "amount": 1500}
    assert type(entry["amount"]) is int
    assert entry["event"] == "transfer_out"
    assert entry["account_id"] == "alice"


def test_account_transfer_exact_boundary_no_fee() -> None:
    """Verify 1000-cent transfer incurs 0 fee, emits audits, and conserves funds."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 1000, 500)

    result: bool = sender.transfer(1000, recipient)

    assert result is True
    assert sender.balance == 0
    assert recipient.balance == 1500
    assert sender.audit_records == [expected_audit_entry("transfer_out", "alice", 1000)]
    assert recipient.audit_records == [expected_audit_entry("transfer_in", "bob", 1000)]
    assert sender.balance + recipient.balance == total_cents


def test_account_transfer_with_fee_and_exact_balance() -> None:
    """Verify 1001-cent transfer incurs 100-cent fee and conserves total + fee."""
    sut = load_sut()
    sender, recipient, total_cents = create_account_pair(sut, 1101, 2000)

    result: bool = sender.transfer(1001, recipient)

    assert result is True
    assert sender.balance == 0
    assert recipient.balance == 3001
    assert sender.audit_records == [expected_audit_entry("transfer_out", "alice", 1001)]
    assert recipient.audit_records == [expected_audit_entry("transfer_in", "bob", 1001)]
    assert sender.balance + recipient.balance + 100 == total_cents


def test_module_level_transfer_and_account_defaults() -> None:
    """Verify Account default balance (10000), repr, and module transfer()."""
    sut = load_sut()
    sender = sut.Account("alice")
    recipient = sut.Account("bob", 2500)
    total_cents: int = 10000 + 2500

    assert repr(sender) == "Account('alice', balance=10000)"
    result: bool = sut.transfer(sender, recipient, 2000)

    assert result is True
    assert sender.balance == 7900
    assert recipient.balance == 4500
    assert sender.audit_records == [expected_audit_entry("transfer_out", "alice", 2000)]
    assert recipient.audit_records == [expected_audit_entry("transfer_in", "bob", 2000)]
    assert sender.balance + recipient.balance + 100 == total_cents


# ---------------------------------------------------------------------------
# Section 4: Positive Parity — Full SettlementService Lifecycle
# ---------------------------------------------------------------------------


def test_settlement_full_lifecycle_with_fee_and_refund() -> None:
    """Verify full lifecycle PENDING -> PROCESSING -> SETTLED -> REFUNDED."""
    sut = load_sut()
    assert sut.VALID_STATES == (
        "PENDING",
        "PROCESSING",
        "SETTLED",
        "FAILED",
        "REFUNDED",
    )

    service = sut.SettlementService()
    sender, recipient, total_cents = create_account_pair(sut, 10000, 5000)

    assert service.initiate("tx-life", sender, recipient, 2000, "key-life") is True
    assert service.get_state("tx-life") == "PENDING"
    assert sender.balance == 10000
    assert recipient.balance == 5000

    assert service.begin_processing("tx-life", "key-life") is True
    assert service.get_state("tx-life") == "PROCESSING"

    assert service.settle("tx-life", "key-life") is True
    assert service.get_state("tx-life") == "SETTLED"
    assert "key-life" in service.processed_keys
    assert sender.balance == 7900
    assert recipient.balance == 7000
    assert sender.audit_records == [expected_audit_entry("transfer_out", "alice", 2000)]
    assert recipient.audit_records == [expected_audit_entry("transfer_in", "bob", 2000)]
    assert sender.balance + recipient.balance + 100 == total_cents

    assert service.refund("tx-life", "key-life") is True
    assert service.get_state("tx-life") == "REFUNDED"
    assert sender.balance == 9900
    assert recipient.balance == 5000
    assert sender.balance + recipient.balance + 100 == total_cents

    # Re-refunding a REFUNDED transaction must be rejected
    assert service.refund("tx-life", "key-life") is False
    assert service.get_state("tx-life") == "REFUNDED"
