from concurrent.futures import ThreadPoolExecutor
from threading import Barrier
from time import perf_counter

from app.access import Actor
from app.domain.contracts import RECORDS
from app.errors import Conflict
from tests.support import CatalogCase

PAGE = 8


def lot_ids():
    return [f"LOT-{trip}-{index}" for trip in range(3) for index in range(PAGE)]


class PendingShelfTests(CatalogCase):
    def setUp(self):
        super().setUp()
        self.seed()
        self.staff = Actor("release-desk", "publisher")

    def page(self, after=0, ceiling=None, limit=100):
        return self.catalog.deltas(self.staff, after, ceiling, limit)

    def three_trips(self):
        start = self.page(limit=PAGE)["ceiling"]
        for trip in range(3):
            events = [{"id": f"LOT-{trip}-{index}", "sequence": 1,
                       "record": {"id": f"LOT-{trip}-{index}", "kind": "lot",
                                  "title": f"新粮 {trip}-{index}"}} for index in range(PAGE)]
            self.edit("ingest", {"events": events}, f"trip-{trip}")
        return start, self.page(start, limit=PAGE)["ceiling"]

    def publish(self, generation, key):
        return self.edit("publish", {"expected_generation": generation, "revision": 1}, key)

    def test_rollback_leaves_new_lots_awaiting_shelf(self):
        start, ceiling = self.three_trips()
        page = self.page(start, ceiling)
        self.assertTrue(all(row["after_publication"] for row in page["changes"]))
        self.assertEqual(page["pending"], 24)
        self.assertEqual(page["pending_ids"], lot_ids())
        target = self.catalog.deltas(self.staff, 0, None, 1)["published_generation"]
        rolled = self.edit("rollback", {"expected_generation": page["published_generation"],
                                        "target_generation": target}, "early-register")
        self.assertEqual(rolled["reason"], "rollback")
        again = self.page(start, ceiling)
        self.assertTrue(all(row["after_publication"] for row in again["changes"]),
                        "the shelf never took the lots, so every one still awaits shelving")
        self.assertEqual(again["pending"], 24)
        self.assertEqual(again["published_generation"], rolled["generation"])

    def test_publish_shelves_everything_and_clears_the_list(self):
        _, ceiling = self.three_trips()
        before = self.page(ceiling, ceiling)
        self.assertEqual(before["pending"], 24)
        release = self.publish(before["published_generation"], "shelve-all")
        after = self.page(ceiling, ceiling)
        self.assertEqual(after["pending"], 0)
        self.assertEqual(after["pending_ids"], [])
        self.assertEqual(after["published_generation"], release["generation"])
        self.assertFalse(any(row["after_publication"] for row in after["changes"]))

    def test_retry_and_continued_paging_after_shelving_stay_consistent(self):
        start, ceiling = self.three_trips()
        first = self.page(start, ceiling, PAGE)
        self.assertEqual(self.page(start, ceiling, PAGE), first)
        release = self.publish(first["published_generation"], "shelve-paged")
        self.assertEqual(release["generation"], first["published_generation"] + 1)
        seen, cursor = [], first["after"]
        while True:
            rest = self.page(cursor, ceiling, PAGE)
            seen.extend(row["id"] for row in rest["changes"])
            self.assertFalse(any(row["after_publication"] for row in rest["changes"]))
            cursor = rest["after"]
            if not rest["has_more"]:
                break
        expected = [key for key in lot_ids() if key not in {row["id"] for row in first["changes"]}]
        self.assertEqual(seen, expected)
        self.assertEqual(self.page(ceiling, ceiling)["pending"], 0)

    def test_withdrawn_head_is_awaiting_until_the_shelf_drops_it(self):
        key = RECORDS[0]["id"]
        self.edit("ingest", {"events": [{"id": key, "sequence": 9, "withdrawn": True}]},
                  "withdraw-lot")
        page = self.page()
        row = next(row for row in page["changes"] if row["id"] == key and row["withdrawn"])
        self.assertTrue(row["after_publication"])
        self.assertEqual(page["pending_ids"], [key])
        self.publish(page["published_generation"], "publish-withdrawal")
        cleared = self.page()
        self.assertEqual(cleared["pending"], 0)

    def test_superseded_versions_are_not_reported_pending(self):
        key = "LOT-RETRY"
        first = {"id": key, "sequence": 1, "record": {"id": key, "kind": "lot", "title": "v1"}}
        second = {"id": key, "sequence": 2, "record": {"id": key, "kind": "lot", "title": "v2"}}
        start = self.page(limit=PAGE)["ceiling"]
        self.edit("ingest", {"events": [first, second]}, "two-versions")
        page = self.page(start)
        rows = {row["sequence"]: row["after_publication"] for row in page["changes"] if row["id"] == key}
        self.assertEqual(rows, {1: False, 2: True})
        self.assertEqual(page["pending_ids"], [key])

    def test_pending_list_head_is_the_earliest_registered_batch(self):
        start = self.page(limit=PAGE)["ceiling"]
        for key in ("LOT-LATER", "LOT-EARLY"):
            self.edit("ingest", {"events": [{"id": key, "sequence": 1,
                        "record": {"id": key, "kind": "lot", "title": key}}]}, f"register-{key}")
        page = self.page(start)
        self.assertEqual(page["pending_ids"], ["LOT-LATER", "LOT-EARLY"],
                         "the driver loads the first item, so ordering must follow registration")

    def test_concurrent_windows_page_the_whole_draft_within_the_deadline(self):
        start, ceiling = self.three_trips()
        expected = lot_ids()
        gate = Barrier(4)

        def window(_):
            gate.wait(timeout=5)
            cursor, seen, worst = start, [], 0.0
            while True:
                began = perf_counter()
                page = self.page(cursor, ceiling, PAGE)
                worst = max(worst, perf_counter() - began)
                seen.extend(row["id"] for row in page["changes"])
                cursor = page["after"]
                if not page["has_more"]:
                    return seen, worst

        with ThreadPoolExecutor(max_workers=4) as pool:
            results = list(pool.map(window, range(4)))
        for seen, worst in results:
            self.assertEqual(seen, expected)
            self.assertLess(worst, 0.040, "a page kept a window waiting past 40 ms")

    def test_cursor_outside_the_draft_is_rejected_and_replays_are_identical(self):
        start, ceiling = self.three_trips()
        first = self.page(start, ceiling, PAGE)
        with self.assertRaises(Conflict):
            self.page(ceiling + 1, ceiling, PAGE)
        self.assertEqual(first, self.page(start, ceiling, PAGE))
