"""Single-controller work selection and feedback from verified work only."""
from collections import defaultdict, deque
import heapq


def _size(row):
    return int(row.get("size") or 0)


class Queue:
    """Disjoint directory shards. One sample per lane, then longest backlog first.

    One work unit represents a file's metadata cost, with a byte allowance for
    large files. Every eighth pick rotates through shards to bound starvation.
    No folder scans, leases or writes take place here.
    """

    def __init__(self, rows):
        self._groups = defaultdict(list)
        self._weights = defaultdict(int)
        self._count = self.bytes = self._turn = 0
        seen, earliest = set(), {}
        for row in rows:
            if row["id"] in seen:
                raise ValueError("duplicate work unit")
            seen.add(row["id"])
            lane = row["lane"]
            key = (lane, row["path"].rpartition("/")[0])
            self._groups[key].append(row)
            self._weights[key] += 1_000_000 + _size(row)
            self._count += 1
            self.bytes += _size(row)
            if lane not in earliest or key < earliest[lane]:
                earliest[lane] = key

        for group in self._groups.values():
            group.sort(key=lambda r: (r["path"], r["id"]), reverse=True)
        self._samples = deque(sorted(earliest.values(), key=lambda x: x[::-1]))
        self._rotate = deque(sorted(self._groups))
        self._heap = [(-weight, key) for key, weight in self._weights.items()]
        heapq.heapify(self._heap)

    @property
    def shards(self):
        return len(self._groups)

    def __len__(self):
        return self._count

    def _choose(self):
        self._turn += 1
        if self._samples:
            return self._samples.popleft()
        if self._turn % 8 == 0:
            while self._rotate[0] not in self._groups:
                self._rotate.popleft()
            key = self._rotate[0]
            self._rotate.rotate(-1)
            return key
        while True:
            negative, key = heapq.heappop(self._heap)
            if self._weights.get(key) == -negative:
                return key

    def take(self, n):
        result = []
        for _ in range(min(n, len(self))):
            key = self._choose()
            row = self._groups[key].pop()
            size = _size(row)
            self.bytes -= size
            self._count -= 1
            self._weights[key] -= 1_000_000 + size
            if self._groups[key]:
                heapq.heappush(self._heap, (-self._weights[key], key))
            else:
                del self._groups[key], self._weights[key]
            result.append(row)
        return result


class Adaptive:
    """Persist small JSON state across checkpoints, including unfinished windows.

    A stable baseline permits a bounded probe. Two windows at the new level
    without a material gain restore the best measured level and stop probing.
    """

    def __init__(self, state):
        self.state = state
        state["slots"] = min(12, max(1, int(state.get("slots", 4))))
        state["batch"] = min(100, max(25, int(state.get("batch", 25))))

    @property
    def slots(self):
        return self.state["slots"]

    @property
    def batch(self):
        return self.state["batch"]

    def observe(self, d, verified, byte_count, elapsed, remaining, backlog_bytes):
        metrics = d.metrics()
        s = self.state
        w = s.setdefault("window", {})
        for key, count in (("verified", verified), ("bytes", byte_count),
                           ("seconds", elapsed), ("requests", metrics["requests"]),
                           ("errors", metrics["errors"]), ("limited", metrics["limited"]),
                           ("retries", metrics["retries"])):
            w[key] = w.get(key, 0) + count
        # Preserve the worst batch p95 rather than averaging quantiles.
        w["p95"] = max(w.get("p95", 0), metrics["p95"])
        latency = s.get("baseline_p95", 0)
        spike = (latency > 0 and w["requests"] >= 25
                 and w["p95"] > max(1.7 * latency, latency + 0.25))
        if remaining and w["seconds"] < 60 and not w["limited"] and not spike:
            return None

        s.pop("window")
        seconds, requests = max(w["seconds"], .001), max(w["requests"], 1)
        fpm = w["verified"] * 60 / seconds
        mbpm = w["bytes"] * 60 / seconds / 1_000_000
        old, old_batch = self.slots, self.batch
        error_rate, retry_rate = w["errors"] / requests, w["retries"] / requests
        w.update(files_per_min=fpm, mb_per_min=mbpm, rps=metrics["rps"],
                 error_rate=error_rate, retry_rate=retry_rate,
                 slots=old, batch=old_batch, remaining=remaining, remaining_bytes=backlog_bytes)

        if w["limited"] or spike or (requests >= 25 and error_rate >= .05):
            reason = "rate_limit" if w["limited"] else ("latency" if spike else "errors")
            d.slow()
            s.update(slots=max(1, old // 2), batch=25, cooldown=2, healthy=0,
                     best=None, plateau=0, paused=False, baseline_p95=0)
        elif (w["seconds"] < 60 or w["verified"] < 20 or requests < 25
              or error_rate > .01 or retry_rate > .01 or remaining < 25):
            reason = "insufficient_or_noisy_sample"
            s["healthy"] = 0
        else:
            # Aim for ~75 seconds per batch, capped at the checkpoint bounds.
            s["batch"] = max(25, min(100, round(fpm * 1.25)))
            s["baseline_p95"] = .8 * (latency or w["p95"]) + .2 * w["p95"]
            if s.get("cooldown", 0):
                reason = "cooldown"
                s["cooldown"] -= 1
            else:
                reason = self._healthy(d, fpm, mbpm, w["bytes"] / w["verified"])
        w.update(next_slots=self.slots, next_batch=self.batch, reason=reason)
        s["last"] = w
        return w

    def _healthy(self, d, fpm, mbpm, mean_size):
        s = self.state
        old = self.slots
        best = s.get("best")
        sample = dict(slots=old, files=fpm, mb=mbpm, size=mean_size)
        if best is None:
            s.update(best=sample, healthy=1, plateau=0)
            return "baseline"
        # Comparing bytes across unlike file sizes can reward slower copies.
        ratio = (mean_size + 1) / (best["size"] + 1)
        if not .5 <= ratio <= 2:
            s.update(best=sample, healthy=1, plateau=0)
            return "workload_changed"

        gain = fpm / best["files"]
        if best["mb"] > 0:
            gain = min(gain * 1.02, .8 * gain + .2 * mbpm / best["mb"])
        if old != best["slots"] and gain < 1.04:
            s["healthy"] = 0
            s["plateau"] = s.get("plateau", 0) + 1
            if s["plateau"] >= 2:
                s.update(slots=best["slots"], paused=True)
                return "restore_best"
            return "no_gain"
        if gain < .8:
            d.slow()
            s.update(slots=max(1, old // 2), batch=25, cooldown=2, healthy=0,
                     best=None, plateau=0, paused=False)
            return "throughput_drop"
        if gain > 1:
            s["best"] = sample
        s["plateau"] = 0
        if s.get("paused"):
            return "hold_best"
        if gain < .95:
            s["healthy"] = 0
            return "unstable"
        s["healthy"] = s.get("healthy", 0) + 1
        if s["healthy"] < 2 or old == 12:
            return "observe" if old < 12 else "slot_limit"
        d.faster()
        s.update(slots=min(7, old + 2) if old < 7 else old + 1, healthy=0)
        return "probe"
