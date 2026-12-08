import tempfile
import unittest
from pathlib import Path
from storage import Store, QueueFull


def update(i, user=123, text="request"):
    return {"update_id": i, "message": {"from": {"id": user}, "chat": {"id": user, "type": "private"}, "text": text}}


class StorageTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self.tmp.name) / "travel.db")

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_offset_and_input_are_saved_together_and_duplicate_cannot_change_payload(self):
        self.store.enqueue(update(10))
        self.assertEqual(self.store.offset(), 11)
        self.store.enqueue(update(10, text="forged"))
        self.assertEqual(self.store.pending()[0]["request"]["text"], "request")

    def test_delete_cancels_older_replies_and_rejects_late_worker_save(self):
        self.store.enqueue(update(1))
        self.store.enqueue(update(2, 456))
        self.store.enqueue(update(3, text="/delete"))
        self.assertFalse(self.store.save_reply("1", {"requestId": "r1", "kind": "itinerary", "text": "private"}))
        rows = self.store.pending()
        self.assertEqual({row["id"] for row in rows}, {"2", "3"})
        self.assertNotIn("request", self.store.db.execute("SELECT COALESCE(payload,'') FROM inbox WHERE id=1").fetchone()[0])

    def test_outbox_is_bounded_without_acknowledging_an_unpersisted_update(self):
        for i in range(1, 1001):
            self.store.enqueue(update(i))
        with self.assertRaises(QueueFull):
            self.store.enqueue(update(1001))
        self.assertEqual(self.store.offset(), 1001)

    def test_marking_done_removes_text_but_preserves_dedupe(self):
        self.store.enqueue(update(1))
        self.store.save_reply("1", {"requestId": "r1", "kind": "itinerary", "text": "private"})
        self.store.mark_acked("1")
        self.assertEqual(self.store.pending(), [])
        row = self.store.db.execute("SELECT payload,reply,user_id FROM inbox WHERE id=1").fetchone()
        self.assertEqual(tuple(row), (None, None, None))
        self.store.enqueue(update(1))
        self.assertEqual(self.store.pending(), [])

    def test_new_in_the_same_batch_cannot_cancel_an_undelivered_delete(self):
        self.store.enqueue(update(1, text="old private text"))
        self.store.enqueue(update(2, text="/delete"))
        self.store.enqueue(update(3, text="/new"))
        first = self.store.pending()
        self.assertEqual([row["request"]["action"] for row in first], ["delete"])
        self.store.mark_acked("2")
        self.assertEqual([row["request"]["action"] for row in self.store.pending()], ["new"])
        self.assertFalse(self.store.active("1"))
