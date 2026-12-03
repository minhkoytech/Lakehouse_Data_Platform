"""Synthetic e-wallet traffic for the CDC pipeline.

Seeds users, wallets and merchants once, then runs a steady stream of top-ups, P2P transfers,
merchant payments and refunds against Postgres, the way a wallet backend would:

- every operation is one database transaction: a pending row, balance updates, double-entry
  ledger lines, then succeeded or failed;
- a transfer that would overdraw a wallet fails with insufficient_funds and writes no ledger;
- clients retry: some requests are sent twice with the same idempotency key, and the unique
  index turns the second one into a no-op.

All names and phone numbers are random and fictitious.
"""

from __future__ import annotations

import collections
import dataclasses
import heapq
import itertools
import logging
import os
import random
import signal
import time
import uuid

log = logging.getLogger("wallet-generator")

TXN_WEIGHTS = {"topup": 20, "p2p": 40, "payment": 35, "refund": 5}
MERCHANT_CATEGORIES = ["food", "transport", "retail", "utilities", "entertainment", "telecom"]
FAMILY = ["Nguyễn", "Trần", "Lê", "Phạm", "Hoàng", "Huỳnh", "Phan", "Vũ", "Võ", "Đặng", "Bùi"]
MIDDLE = ["Văn", "Thị", "Minh", "Ngọc", "Hữu", "Thanh", "Đức", "Quốc", "Bảo", "Gia"]
GIVEN = [
    "An",
    "Bình",
    "Châu",
    "Dũng",
    "Giang",
    "Hà",
    "Hùng",
    "Khánh",
    "Lan",
    "Linh",
    "Mai",
    "Nam",
    "Phúc",
    "Quân",
    "Sơn",
    "Trang",
    "Tuấn",
    "Vy",
    "Yến",
]


def ledger_entries(
    txn_type: str,
    amount: int,
    from_wallet: int | None = None,
    to_wallet: int | None = None,
    merchant: int | None = None,
) -> list[tuple[str, int | None, int]]:
    """Double-entry lines (account, wallet_id, signed amount) for a succeeded transaction.

    The lines of one transaction always sum to zero: money only moves, it is never created.
    """
    if txn_type == "topup":
        return [("external:bank", None, -amount), (f"wallet:{to_wallet}", to_wallet, amount)]
    if txn_type == "p2p":
        return [
            (f"wallet:{from_wallet}", from_wallet, -amount),
            (f"wallet:{to_wallet}", to_wallet, amount),
        ]
    if txn_type == "payment":
        return [
            (f"wallet:{from_wallet}", from_wallet, -amount),
            (f"merchant:{merchant}", None, amount),
        ]
    if txn_type == "refund":
        return [(f"merchant:{merchant}", None, -amount), (f"wallet:{to_wallet}", to_wallet, amount)]
    raise ValueError(f"unknown transaction type: {txn_type}")


def random_amount(txn_type: str, rng: random.Random) -> int:
    """A plausible VND amount, rounded like real prices."""
    if txn_type == "topup":
        return rng.randint(5, 200) * 10_000  # 50,000 to 2,000,000
    if txn_type == "p2p":
        return rng.randint(10, 1_000) * 1_000  # 10,000 to 1,000,000
    if txn_type == "payment":
        return rng.randint(5, 500) * 1_000  # 5,000 to 500,000
    raise ValueError(f"no random amount for {txn_type}")


FRAUD_KINDS = ("velocity_p2p", "topup_drain", "failed_attempts")
# Far above any balance the normal traffic builds up, so these payments always fail.
UNPAYABLE_AMOUNT = 50_000_000


@dataclasses.dataclass(frozen=True)
class Step:
    """One operation of a fraud scenario, `offset_s` seconds after the scenario starts."""

    offset_s: float
    txn_type: str
    amount: int
    from_wallet: int | None = None
    to_wallet: int | None = None
    merchant: int | None = None


def plan_scenario(
    kind: str, rng: random.Random, wallet: int, others: list[int], merchants: list[int]
) -> list[Step]:
    """The operations of one fraud scenario against `wallet`, spread over a short time.

    velocity_p2p     a top-up, then 6 outgoing P2P transfers about 3 s apart
    topup_drain      a top-up of 3-5 million VND, drained by one P2P of 85-95% within 45 s
    failed_attempts  4 payments the wallet cannot afford, 5 s apart (card testing)

    Normal traffic never tops up more than 2 million VND or sends this many transfers from one
    wallet in a minute, so detections can be scored against these labelled scenarios.
    """
    if kind == "velocity_p2p":
        steps = [Step(0, "topup", 2_000_000, to_wallet=wallet)]
        for i in range(6):
            amount = rng.randint(100, 250) * 1_000
            steps.append(Step(3 * (i + 1), "p2p", amount, wallet, rng.choice(others)))
        return steps
    if kind == "topup_drain":
        topup = rng.randint(30, 50) * 100_000
        drain = topup * rng.randint(85, 95) // 100 // 1_000 * 1_000
        return [
            Step(0, "topup", topup, to_wallet=wallet),
            Step(rng.uniform(15, 45), "p2p", drain, wallet, rng.choice(others)),
        ]
    if kind == "failed_attempts":
        return [
            Step(5 * i, "payment", UNPAYABLE_AMOUNT, wallet, merchant=rng.choice(merchants))
            for i in range(4)
        ]
    raise ValueError(f"unknown fraud scenario: {kind}")


def random_phone(rng: random.Random) -> str:
    return rng.choice(["09", "03", "07", "08"]) + "".join(rng.choices("0123456789", k=8))


def random_name(rng: random.Random) -> str:
    return f"{rng.choice(FAMILY)} {rng.choice(MIDDLE)} {rng.choice(GIVEN)}"


class WalletTraffic:
    """Writes wallet operations to Postgres through a psycopg 3 connection."""

    def __init__(self, conn, rng: random.Random, retry_rate: float = 0.02) -> None:
        self.conn = conn
        self.rng = rng
        self.retry_rate = retry_rate
        self.wallet_ids: list[int] = []
        self.merchant_ids: list[int] = []
        self.user_ids: list[int] = []
        self.recent_payments: collections.deque = collections.deque(maxlen=5_000)
        self.counts: collections.Counter = collections.Counter()

    # ---------------------------------------------------------------- setup
    def seed(self, users: int, merchants: int) -> None:
        with self.conn.cursor() as cur:
            cur.execute("SELECT count(*) FROM users")
            if cur.fetchone()[0] == 0:
                log.info("seeding %s users with wallets and %s merchants", users, merchants)
                with self.conn.transaction():
                    for _ in range(users):
                        cur.execute(
                            "INSERT INTO users (phone, full_name) VALUES (%s, %s) "
                            "ON CONFLICT (phone) DO NOTHING RETURNING user_id",
                            (random_phone(self.rng), random_name(self.rng)),
                        )
                        row = cur.fetchone()
                        if row:
                            cur.execute("INSERT INTO wallets (user_id) VALUES (%s)", row)
                    for i in range(merchants):
                        cur.execute(
                            "INSERT INTO merchants (name, category) VALUES (%s, %s)",
                            (f"Merchant {i + 1:04d}", self.rng.choice(MERCHANT_CATEGORIES)),
                        )
            cur.execute("SELECT wallet_id FROM wallets ORDER BY wallet_id")
            self.wallet_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT merchant_id FROM merchants ORDER BY merchant_id")
            self.merchant_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT user_id FROM users ORDER BY user_id")
            self.user_ids = [r[0] for r in cur.fetchall()]
            cur.execute("SELECT count(*) FROM ledger_entries")
            fresh = cur.fetchone()[0] == 0
        if fresh:
            # Give every wallet some money so transfers mostly succeed from the start.
            for wallet_id in self.wallet_ids:
                self.execute("topup", random_amount("topup", self.rng), to_wallet=wallet_id)

    # ---------------------------------------------------------------- one operation
    def execute(
        self,
        txn_type: str,
        amount: int,
        from_wallet: int | None = None,
        to_wallet: int | None = None,
        merchant: int | None = None,
        refund_of: uuid.UUID | None = None,
        idempotency_key: str | None = None,
    ) -> str:
        """Run one operation in one database transaction; return its outcome."""
        txn_id = uuid.uuid4()
        key = idempotency_key or uuid.uuid4().hex
        with self.conn.transaction(), self.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO transactions (txn_id, idempotency_key, txn_type, from_wallet_id, "
                "to_wallet_id, merchant_id, refund_of, amount, status) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, 'pending') "
                "ON CONFLICT (idempotency_key) DO NOTHING RETURNING txn_id",
                (txn_id, key, txn_type, from_wallet, to_wallet, merchant, refund_of, amount),
            )
            if cur.fetchone() is None:
                return "duplicate"
            if from_wallet is not None:
                # Debit only if the money is there: the check and the update are one statement.
                cur.execute(
                    "UPDATE wallets SET balance = balance - %s, updated_at = now() "
                    "WHERE wallet_id = %s AND status = 'active' AND balance >= %s "
                    "RETURNING wallet_id",
                    (amount, from_wallet, amount),
                )
                if cur.fetchone() is None:
                    cur.execute(
                        "UPDATE transactions SET status = 'failed', "
                        "failure_reason = 'insufficient_funds', updated_at = now() "
                        "WHERE txn_id = %s",
                        (txn_id,),
                    )
                    return "failed"
            if to_wallet is not None:
                cur.execute(
                    "UPDATE wallets SET balance = balance + %s, updated_at = now() "
                    "WHERE wallet_id = %s",
                    (amount, to_wallet),
                )
            cur.executemany(
                "INSERT INTO ledger_entries (txn_id, account, wallet_id, amount) "
                "VALUES (%s, %s, %s, %s)",
                [
                    (txn_id, account, wallet, signed)
                    for account, wallet, signed in ledger_entries(
                        txn_type, amount, from_wallet, to_wallet, merchant
                    )
                ],
            )
            cur.execute(
                "UPDATE transactions SET status = 'succeeded', updated_at = now() "
                "WHERE txn_id = %s",
                (txn_id,),
            )
        if txn_type == "payment":
            self.recent_payments.append((txn_id, from_wallet, merchant, amount))
        if self.rng.random() < self.retry_rate:
            # The client did not see the response and sends the same request again.
            self.counts[
                self.execute(
                    txn_type,
                    amount,
                    from_wallet,
                    to_wallet,
                    merchant,
                    refund_of,
                    idempotency_key=key,
                )
            ] += 1
        return "succeeded"

    def step(self) -> str:
        """One random operation, weighted like real wallet traffic."""
        rng = self.rng
        if rng.random() < 0.005:
            with self.conn.cursor() as cur:
                cur.execute(
                    "UPDATE users SET kyc_level = least(kyc_level + 1, 3), updated_at = now() "
                    "WHERE user_id = %s",
                    (rng.choice(self.user_ids),),
                )
            return "kyc_update"
        txn_type = rng.choices(list(TXN_WEIGHTS), weights=list(TXN_WEIGHTS.values()))[0]
        if txn_type == "refund" and self.recent_payments:
            txn_id, wallet, merchant, amount = self.recent_payments.popleft()
            return self.execute(
                "refund", amount, to_wallet=wallet, merchant=merchant, refund_of=txn_id
            )
        if txn_type in ("topup", "refund"):
            return self.execute(
                "topup", random_amount("topup", rng), to_wallet=rng.choice(self.wallet_ids)
            )
        if txn_type == "p2p":
            sender, receiver = rng.sample(self.wallet_ids, 2)
            return self.execute(
                "p2p", random_amount("p2p", rng), from_wallet=sender, to_wallet=receiver
            )
        return self.execute(
            "payment",
            random_amount("payment", rng),
            from_wallet=rng.choice(self.wallet_ids),
            merchant=rng.choice(self.merchant_ids),
        )


class FraudInjector:
    """Starts a labelled fraud scenario every so often and runs its steps on schedule,
    between the normal operations. Ground truth goes to fraud_scenarios, a table outside the
    CDC publication, so detectors never see the labels."""

    def __init__(self, traffic: WalletTraffic, per_hour: float) -> None:
        self.traffic = traffic
        self.interval = 3600 / per_hour if per_hour > 0 else None
        self.next_start = time.monotonic() + 60
        self.queue: list[tuple[float, int, uuid.UUID, Step]] = []
        self.remaining: dict[uuid.UUID, int] = {}
        self.seq = itertools.count()
        with traffic.conn.cursor() as cur:
            # completed_at stays NULL when the generator stops mid-scenario; the evaluation
            # leaves such scenarios out instead of counting them as missed.
            cur.execute(
                "CREATE TABLE IF NOT EXISTS fraud_scenarios ("
                " scenario_id UUID PRIMARY KEY,"
                " kind VARCHAR(30) NOT NULL,"
                " wallet_id BIGINT NOT NULL REFERENCES wallets (wallet_id),"
                " steps SMALLINT NOT NULL,"
                " injected_at TIMESTAMPTZ NOT NULL DEFAULT now(),"
                " completed_at TIMESTAMPTZ)"
            )

    def tick(self) -> None:
        now = time.monotonic()
        if self.interval and now >= self.next_start:
            self.start(self.traffic.rng.choice(FRAUD_KINDS), now)
            self.next_start = now + self.interval
        while self.queue and self.queue[0][0] <= now:
            _, _, scenario_id, step = heapq.heappop(self.queue)
            outcome = self.traffic.execute(
                step.txn_type, step.amount, step.from_wallet, step.to_wallet, step.merchant
            )
            self.traffic.counts[f"fraud_{outcome}"] += 1
            self.remaining[scenario_id] -= 1
            if not self.remaining[scenario_id]:
                del self.remaining[scenario_id]
                with self.traffic.conn.cursor() as cur:
                    cur.execute(
                        "UPDATE fraud_scenarios SET completed_at = now() WHERE scenario_id = %s",
                        (scenario_id,),
                    )

    def start(self, kind: str, now: float) -> None:
        rng, traffic = self.traffic.rng, self.traffic
        wallet = rng.choice(traffic.wallet_ids)
        others = [w for w in rng.sample(traffic.wallet_ids, 10) if w != wallet]
        steps = plan_scenario(kind, rng, wallet, others, traffic.merchant_ids)
        scenario_id = uuid.uuid4()
        with traffic.conn.cursor() as cur:
            cur.execute(
                "INSERT INTO fraud_scenarios (scenario_id, kind, wallet_id, steps) "
                "VALUES (%s, %s, %s, %s)",
                (scenario_id, kind, wallet, len(steps)),
            )
        self.remaining[scenario_id] = len(steps)
        for step in steps:
            heapq.heappush(self.queue, (now + step.offset_s, next(self.seq), scenario_id, step))
        traffic.counts[f"scenario_{kind}"] += 1
        log.info("injected %s on wallet %s (%s steps)", kind, wallet, len(steps))


def connect(dsn: str, attempts: int = 60):
    import psycopg

    for attempt in range(1, attempts + 1):
        try:
            return psycopg.connect(dsn, autocommit=True)
        except psycopg.OperationalError:
            if attempt == attempts:
                raise
            log.info("waiting for the wallet database (%s/%s)", attempt, attempts)
            time.sleep(2)
    raise RuntimeError("unreachable")


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    dsn = (
        f"host={os.environ.get('WALLET_DB_HOST', 'wallet-db')} dbname=wallet user=wallet "
        f"password={os.environ['WALLET_DB_PASSWORD']}"
    )
    rate = float(os.environ.get("TXN_PER_SECOND", "20"))
    seed = os.environ.get("RANDOM_SEED")
    traffic = WalletTraffic(connect(dsn), random.Random(int(seed) if seed else None))
    traffic.seed(
        int(os.environ.get("SEED_USERS", "2000")), int(os.environ.get("SEED_MERCHANTS", "200"))
    )

    running = True

    def stop(*_: object) -> None:
        nonlocal running
        running = False

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)

    fraud = FraudInjector(traffic, float(os.environ.get("FRAUD_SCENARIOS_PER_HOUR", "12")))

    log.info("generating about %s operations per second", rate)
    interval, next_at, last_report = 1 / rate, time.monotonic(), time.monotonic()
    while running:
        traffic.counts[traffic.step()] += 1
        fraud.tick()
        next_at += interval
        time.sleep(max(0.0, next_at - time.monotonic()))
        if time.monotonic() - last_report >= 30:
            log.info("totals: %s", dict(traffic.counts))
            last_report = time.monotonic()
    log.info("stopped; totals: %s", dict(traffic.counts))


if __name__ == "__main__":
    main()
