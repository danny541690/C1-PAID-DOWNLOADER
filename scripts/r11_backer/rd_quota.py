"""A short, fenced permit window for the existing B00 Drive CAS journal."""

from collections import defaultdict
from contextlib import contextmanager
from dataclasses import dataclass
from time import monotonic

from . import autonomous_quota as quota
from .integration_pilot import digest, encode
from .quota import HOUR_MS, paced_slot
from .release_rehearsal import require

WINDOW_SIZE = 6
WINDOW_HORIZON_MS = 25_000
START_LEAD_MS = 2_500
SEND_GRACE_MS = 4_000
RESULT_BATCH = 8
RESULT_MAX_WAIT_MS = 3_000


@dataclass(frozen=True)
class Ticket:
    grant: quota.Grant
    request_id: str
    logical_lane: str
    execution_lane: str
    worker_id: str
    commit_sha256: str
    revision: int
    reserved_at: int

    def evidence(self):
        return {"reservation_id": self.grant.identifier, "request_id": self.request_id,
                "attempt_id": self.grant.identifier, "logical_lane": self.logical_lane, "execution_lane": self.execution_lane,
                "worker_id": self.worker_id, "send_after_ms": self.grant.planned, "expires_ms": self.grant.deadline,
                "reserved_at_ms": self.reserved_at,
                "fence": self.grant.epoch, "commit_sha256": self.commit_sha256, "journal_sequence": self.revision}


class AccountBroker(quota.AccountBroker):
    def __init__(self, journal, owner, clock=quota.utc_ms, *, current_view=None, coalesce=False):
        if current_view is None:
            current_view = quota.open_book(journal, parallel=True)
        super().__init__(journal, owner, clock, current_view=current_view)
        self.tickets = {}
        self.outcomes = {}
        self.first_result = None
        self.latencies = defaultdict(list)
        self.coalesce = coalesce

    @contextmanager
    def timed_lock(self):
        began = monotonic()
        with self.lock:
            self.latencies["b00_lock_wait"].append(monotonic() - began)
            yield

    def commit(self, now, steps, metric):
        began = monotonic()
        self._append({"action": "transaction", "now": now, "steps": steps})
        self.latencies[metric].append(monotonic() - began)

    def reserve_window(self, claims):
        """The caller has already persisted all claims and their reserved stage IDs."""
        require(0 < len(claims) <= WINDOW_SIZE, "RD_WINDOW_SIZE")
        with self.timed_lock():
            now = self.clock()
            fence = self.assert_writer(now, WINDOW_HORIZON_MS + SEND_GRACE_MS)
            if self.book["auth_hold"] or self.book["paused"] > now:
                raise quota.Deferred("B00_NEXT_PACED_SLOT", self.book["paused"])
            if self.tickets:
                raise quota.Deferred("RD_OUTSTANDING_PERMITS")
            if not self.coalesce or len(self.outcomes) > 16 - len(claims):
                self.flush_due(force=True)
            now = self.clock()
            results = self.result_steps(now)
            view = quota.apply(self.book, {"action": "transaction", "now": now, "steps": results}) if results else self.book
            limit = view["limit"]
            marks = [x["charge"] for x in view["events"]]
            occupied = {x["id"] for x in view["events"]} | set(view["preflight"]["attempts"])
            tail = max((x["charge"] for x in view["events"] if not x["known"]), default=0)
            previous = max(view["last_start"] or 0, self.local_start or 0, tail)
            steps = []
            for claim in claims:
                identity = claim["grant_id"]
                require(claim["lane"] in quota.LANES and claim["logical_lane"] in quota.LANES and
                        claim["execution_lane"] in quota.LANES and identity not in occupied, "RD_RESERVATION_IDENTITY")
                if claim["params"]["dataset"] in view["denied"]:
                    continue
                planned = paced_slot(marks, now + START_LEAD_MS, limit, last_start=previous)
                if planned >= now + WINDOW_HORIZON_MS:
                    if not steps:
                        self.flush_due(force=True)
                        raise quota.Deferred("B00_NEXT_PACED_SLOT", planned)
                    break
                deadline = planned + SEND_GRACE_MS
                occupied.add(identity)
                marks.append(deadline)
                previous = planned
                event = {"id": identity, "planned": planned, "charge": deadline, "kind": "data", "lane": claim["lane"],
                         "fence": fence["epoch"], "scope": claim["params"]["dataset"], "preflight": False, "known": False,
                         "request_id": claim["request_id"], "attempt_id": identity, "logical_lane": claim["logical_lane"],
                         "execution_lane": claim["execution_lane"], "worker_id": claim["worker_id"],
                         "controller_owner": self.owner}
                steps.append({"action": "reserve", "event": event})
            if not steps:
                self.flush_due(force=True)
                return {}
            if results:
                self.commit(now, results + steps, "b00_result_reservation_drive_cas")
                self.clear_results(now)
            else:
                self.commit(now, steps, "b00_reservation_drive_cas")
            sha = digest(encode(self.record))
            for step in steps:
                e = step["event"]
                grant = quota.Grant(e["id"], e["planned"], e["charge"], e["fence"])
                self.tickets[e["id"]] = Ticket(grant, e["request_id"], e["logical_lane"], e["execution_lane"],
                                               e["worker_id"], sha, self.record["sequence"], now)
            return dict(self.tickets)

    def window_ready(self, ticket):
        period = (HOUR_MS + self.book["limit"] - 1) // self.book["limit"]
        return max(ticket.grant.planned, (self.local_start or 0) + period)

    def consume(self, ticket):
        with self.timed_lock():
            grant = ticket.grant
            now = self.clock()
            lease = self.assert_writer(now)
            require(self.tickets.get(grant.identifier) == ticket and lease["epoch"] == grant.epoch and
                    grant.identifier not in self.used_grants, "RD_PERMIT_USED_OR_UNFENCED")
            event = next(x for x in self.book["events"] if x["id"] == grant.identifier)
            if self.book["auth_hold"] or self.book["paused"] > now or event["scope"] in self.book["denied"]:
                self.tickets.pop(grant.identifier)
                self.result(grant, None, status="NOT_SENT")
                raise quota.Deferred("RD_RESERVED_NOT_SENT", max(self.book["paused"], now))
            due = self.window_ready(ticket)
            if now > grant.deadline or due > grant.deadline:
                self.tickets.pop(grant.identifier)
                self.result(grant, None, status="NOT_SENT")
                raise quota.Deferred("RD_RESERVED_NOT_SENT", now)
            if due > now:
                raise quota.Deferred("RD_PERMIT_NOT_DUE", due)
            self.tickets.pop(grant.identifier)
            self.used_grants.add(grant.identifier)
            self.local_start = now
            self.latencies["b00_scheduled_wait"].append((now - ticket.reserved_at) / 1000)
            self.latencies["b00_dispatch_slip"].append((now - grant.planned) / 1000)
            return grant, now

    def result(self, grant, started, *, status, code=None, retry_after=None, transient=False, observed=None):
        with self.timed_lock():
            now = self.clock()
            lease = self.assert_writer(now)
            event = next((e for e in self.book["events"] if e["id"] == grant.identifier), None)
            require(event and event["fence"] == lease["epoch"] and "status" not in event and
                    grant.identifier not in self.outcomes, "B00_RESULT_IDENTITY")
            if started is not None:
                require(grant.planned <= started <= grant.deadline and grant.identifier in self.used_grants, "RD_RESULT_SEND_BOUND")
            self.outcomes[grant.identifier] = {"started": started, "status": status, "code": code,
                                               "retry_after": retry_after, "transient": transient, "observed": observed}
            if self.first_result is None:
                self.first_result = now
            # A provider denial or cooldown takes effect synchronously before another ticket can send.
            self.flush_due(force=code in {401, 402, 403, 429} or transient)

    def flush_due(self, *, force=False):
        with self.timed_lock():
            now = self.clock()
            if self.tickets and not force:
                return
            if not self.outcomes or not (force or len(self.outcomes) >= RESULT_BATCH or now - self.first_result >= RESULT_MAX_WAIT_MS):
                return
            self.assert_writer(now)
            self.commit(now, self.result_steps(now), "b00_result_drive_cas")
            self.clear_results(now)

    def result_steps(self, now):
        prior = self.book
        steps = []
        events = {event["id"]: event for event in prior["events"]}
        for identity, outcome in self.outcomes.items():
            event = events[identity]
            started = outcome["started"]
            policy = quota.response_policy(prior, now, kind=event["kind"], scope=event["scope"], code=outcome["code"],
                retry_after=outcome["retry_after"], transient=outcome["transient"], observed=outcome["observed"]) if started is not None else {}
            prior = prior | policy
            steps.append({"action": "result", "id": identity, "started": started, "status": outcome["status"], "policy": policy})
        return steps

    def clear_results(self, now):
        self.latencies["b00_result_buffer_wait"].append((now - self.first_result) / 1000)
        self.outcomes.clear()
        self.first_result = None

    def close(self):
        if not self.closed:
            self.flush_due(force=True)
        super().close()
