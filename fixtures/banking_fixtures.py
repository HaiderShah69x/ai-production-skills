"""
fixtures/banking_fixtures.py — Clean reference banking service.

Serves as the baseline target for dynamic AST mutation testing.
All balances and amounts are represented in integer cents ($100.00 = 10000 cents).
"""

from typing import Dict, List


def calculate_fee(amount_cents: int) -> int:
    """Calculate transfer fee: transfers over $10.00 (1000 cents) incur a $1.00 (100 cents) fee."""
    if amount_cents > 1000:
        return 100
    return 0


def audit_log(event: str, account_id: str, amount_cents: int) -> Dict[str, object]:
    """Generate an immutable audit log entry for a transaction event."""
    return {"event": event, "account_id": account_id, "amount": amount_cents}


class Account:
    def __init__(self, name: str, balance: int = 10000) -> None:
        self.name = name
        self.balance = balance  # in integer cents
        self.audit_records: List[Dict[str, object]] = []

    def transfer(self, amount: int, recipient: "Account") -> bool:
        """
        Transfer amount in integer cents from self to recipient.
        Strict validation rules:
          1. amount must be > 0 (rejects zero and negative)
          2. total deduction (amount + fee) must be <= self.balance (rejects overdraft)
        Returns True on success, False on validation failure.
        """
        if amount <= 0:
            return False
        fee = calculate_fee(amount)
        total = amount + fee
        if total > self.balance:
            return False

        self.balance -= total
        recipient.balance += amount
        self.audit_records.append(audit_log("transfer_out", self.name, amount))
        recipient.audit_records.append(audit_log("transfer_in", recipient.name, amount))
        return True

    def __repr__(self) -> str:
        return f"Account({self.name!r}, balance={self.balance})"


def transfer(source: Account, target: Account, amount_cents: int) -> bool:
    """Module-level transfer delegator."""
    return source.transfer(amount_cents, target)


# ---------------------------------------------------------------------------
# State-Driven Settlement Service
# ---------------------------------------------------------------------------

VALID_STATES = ("PENDING", "PROCESSING", "SETTLED", "FAILED", "REFUNDED")


class InvalidIdempotencyKeyError(ValueError):
    """Raised when an idempotency key is missing, empty, or non-string."""


class IdempotencyMismatchError(ValueError):
    """Raised when an idempotency key does not match the transaction's recorded key."""


class SettlementService:
    """
    State-driven payment settlement engine enforcing strict state-machine
    transitions and idempotency key invariants:
      - Lifecycle: PENDING -> PROCESSING -> SETTLED (or FAILED) -> REFUNDED
      - Cannot settle an already SETTLED, REFUNDED, or FAILED transaction.
      - Cannot transition any state without a valid matching idempotency key.
    """

    def __init__(self) -> None:
        self.transactions: Dict[str, Dict[str, object]] = {}
        self.processed_keys: set[str] = set()

    def initiate(
        self,
        tx_id: str,
        source: Account,
        recipient: Account,
        amount_cents: int,
        idempotency_key: str,
    ) -> bool:
        if not idempotency_key or not isinstance(idempotency_key, str):
            raise InvalidIdempotencyKeyError("Malformed key")
        if tx_id in self.transactions:
            return False
        if amount_cents <= 0:
            return False

        self.transactions[tx_id] = {
            "source": source,
            "recipient": recipient,
            "amount": amount_cents,
            "state": "PENDING",
            "idempotency_key": idempotency_key,
        }
        return True

    def begin_processing(self, tx_id: str, idempotency_key: str) -> bool:
        if not idempotency_key or not isinstance(idempotency_key, str):
            raise InvalidIdempotencyKeyError("Malformed key")
        tx = self.transactions.get(tx_id)
        if tx is None:
            return False
        if tx["state"] != "PENDING":
            return False
        if tx["idempotency_key"] != idempotency_key:
            raise IdempotencyMismatchError("Key mismatch")

        tx["state"] = "PROCESSING"
        return True

    def settle(self, tx_id: str, idempotency_key: str) -> bool:
        if not idempotency_key or not isinstance(idempotency_key, str):
            raise InvalidIdempotencyKeyError("Malformed key")
        if idempotency_key in self.processed_keys:
            return False
        tx = self.transactions.get(tx_id)
        if tx is None:
            return False
        if tx["state"] in ("SETTLED", "REFUNDED", "FAILED"):
            return False
        if tx["state"] != "PROCESSING":
            return False
        if tx["idempotency_key"] != idempotency_key:
            raise IdempotencyMismatchError("Key mismatch")

        source: Account = tx["source"]  # type: ignore[assignment]
        recipient: Account = tx["recipient"]  # type: ignore[assignment]
        amount: int = tx["amount"]  # type: ignore[assignment]

        if not source.transfer(amount, recipient):
            tx["state"] = "FAILED"
            return False

        tx["state"] = "SETTLED"
        self.processed_keys.add(idempotency_key)
        return True

    def refund(self, tx_id: str, idempotency_key: str) -> bool:
        if not idempotency_key or not isinstance(idempotency_key, str):
            raise InvalidIdempotencyKeyError("Malformed key")
        tx = self.transactions.get(tx_id)
        if tx is None:
            return False
        if tx["state"] != "SETTLED":
            return False
        if tx["idempotency_key"] != idempotency_key:
            raise IdempotencyMismatchError("Key mismatch")

        source: Account = tx["source"]  # type: ignore[assignment]
        recipient: Account = tx["recipient"]  # type: ignore[assignment]
        amount: int = tx["amount"]  # type: ignore[assignment]

        recipient.balance -= amount
        source.balance += amount
        tx["state"] = "REFUNDED"
        return True

    def get_state(self, tx_id: str) -> str | None:
        tx = self.transactions.get(tx_id)
        if tx is None:
            return None
        return str(tx["state"])
