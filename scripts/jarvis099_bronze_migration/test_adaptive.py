import json
import unittest

from adaptive import Adaptive, Queue


class Limiter:
    def __init__(self):
        self.cuts = self.raises = 0
        self.new = {}

    def metrics(self):
        overrides, self.new = self.new, {}
        return dict(p95=.4, requests=140, limited=0, errors=0, retries=0, rps=10) | overrides

    def slow(self):
        self.cuts += 1

    def faster(self):
        self.raises += 1


class AdaptiveTest(unittest.TestCase):
    def setUp(self):
        self.d = Limiter()
        self.a = Adaptive({})

    def window(self, n=30, elapsed=60, **metrics):
        self.d.new = metrics
        return self.a.observe(self.d, n, n * 1000, elapsed, 300, 300000)

    def test_baseline_resume_probe_and_plateau(self):
        self.assertIsNone(self.window(15, 30))
        self.a = Adaptive(json.loads(json.dumps(self.a.state)))
        record = self.window(15, 30)
        self.assertEqual((record["files_per_min"], record["mb_per_min"]), (30, .03))
        self.assertEqual(self.window()["next_slots"], 6)
        self.assertEqual(self.window()["reason"], "no_gain")
        self.assertEqual(self.window()["next_slots"], 4)
        self.assertEqual(self.window()["reason"], "hold_best")

    def test_immediate_throttle_and_cooldown(self):
        self.window()
        self.window()
        report = self.window(10, 10, limited=1, errors=1)
        self.assertEqual((report["next_slots"], self.d.cuts), (3, 1))
        self.assertEqual(self.window()["reason"], "cooldown")
        self.assertEqual(self.window()["reason"], "cooldown")
        self.assertEqual(self.window(20, 11, p95=1.5)["next_slots"], 1)
        self.assertEqual(self.window(5, 3, limited=2)["next_slots"], 1)

    def test_limits_and_noisy_data(self):
        for _ in range(4):
            self.window(5)
            self.window(50, retries=4)
        self.assertEqual(self.a.slots, 4)
        for i in range(20):
            self.window(30 + 6 * i)
        self.assertEqual((self.a.slots, self.a.batch), (12, 100))
        self.assertEqual(self.window(40)["reason"], "throughput_drop")


class QueueTest(unittest.TestCase):
    def test_disjoint_order_and_weight(self):
        rows = [
            {"lane": lane, "path": f"{year}/{lane}/{i:04}", "id": i, "size": "10"}
            for i, (year, lane) in enumerate(
                [(2001, "B"), (1981, "B"), (2017, "A")] + [(2004, "A")] * 100)
        ]
        q = Queue(rows)
        self.assertEqual([r["id"] for r in q.take(2)], [1, 3])
        self.assertEqual((len(q), q.bytes, q.shards), (101, 1010, 3))
        self.assertTrue(all(r["lane"] == "A" for r in q.take(5)))
        self.assertIn(0, [r["id"] for r in q.take(17)])
        self.assertEqual(len(q.take(500)), 79)
        self.assertEqual((len(q), q.bytes, q.shards), (0, 0, 0))
        with self.assertRaises(ValueError):
            Queue(rows + rows)


if __name__ == "__main__":
    unittest.main()
