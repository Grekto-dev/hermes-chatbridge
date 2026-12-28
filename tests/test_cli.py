"""``chatbridge`` CLI: what the user does from the command line (policy, requests, aliases)."""
import contextlib
import io
import unittest

from chatbridge import cli, core, doctor, outbox
from chatbridge import gateway as gateway_module

from helpers import LEAD, LEGACY, OPS, Base

GONE_A, GONE_B = "local-deleted0000000000aaaa", "local-deleted0000000000bbbb"


class CliBase(Base):
    def setUp(self):
        super().setUp()
        real = cli.LiveGateway
        cli.LiveGateway = lambda: self.gw
        self.addCleanup(lambda: setattr(cli, "LiveGateway", real))

    def run_cli(self, *argv):
        out, err, code = io.StringIO(), io.StringIO(), 0
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            try:
                cli.main(list(argv))
            except SystemExit as exc:
                code = exc.code or 0
        return code, out.getvalue(), err.getvalue()

    def pairs(self):
        return sorted((link["from"], link["to"]) for link in core.load_policy()["links"])


class PolicyTests(CliBase):
    def test_allow_and_revoke_by_title(self):
        code, out, _ = self.run_cli("allow", "project coordinator", "build agent", "--both", "--note", "test")
        self.assertEqual((code, out.count("allowed:")), (0, 2))
        self.assertEqual(self.pairs(), sorted([(LEAD, OPS), (OPS, LEAD)]))
        self.assertEqual(core.load_policy()["links"][0]["by"], "cli")
        self.run_cli("revoke", "project coordinator", "build agent")
        self.assertEqual(self.pairs(), [(OPS, LEAD)])

    def test_unknown_chat_is_an_error_and_changes_nothing(self):
        code, _, err = self.run_cli("allow", "zzz nonexistent", "build agent")
        self.assertEqual(code, 2)
        self.assertIn("error:", err)
        self.assertEqual(self.pairs(), [])

    def test_allow_releases_messages_that_were_waiting_for_that_path(self):
        self.bridge().send(LEAD, LEGACY, "waiting", asker=None)
        code, out, _ = self.run_cli("allow", LEAD, LEGACY)
        self.assertEqual(code, 0)
        self.assertIn("1 waiting message(s) released", out)
        self.assertEqual([s["session_id"] for s in self.gw.sent], [LEGACY])

    def test_revoke_works_for_a_chat_that_was_deleted(self):
        # Regression: deleted chats left their path stuck in the policy, with no way to revoke it.
        self.allow((GONE_A, GONE_B), (LEAD, OPS))
        code, out, err = self.run_cli("revoke", GONE_A, GONE_B)
        self.assertEqual((code, err), (0, ""))
        self.assertIn("revoked", out)
        self.assertEqual(self.pairs(), [(LEAD, OPS)])

    def test_revoke_accepts_a_unique_id_prefix_of_a_deleted_chat(self):
        self.allow((GONE_A, LEAD))
        self.assertEqual(self.run_cli("revoke", GONE_A[:26], "project coordinator")[0], 0)
        self.assertEqual(self.pairs(), [])
        self.allow((GONE_A, LEAD), (GONE_B, LEAD))
        code, _, _ = self.run_cli("revoke", "local-deleted", "project coordinator")   # ambiguous prefix
        self.assertEqual(code, 2)
        self.assertEqual(len(self.pairs()), 2)

    def test_links_flags_paths_to_deleted_chats(self):
        self.allow((LEAD, OPS), (GONE_A, GONE_B))
        _, out, _ = self.run_cli("links")
        lines = out.splitlines()
        self.assertNotIn("deleted chat", lines[0])
        self.assertIn("⚠ deleted chat", lines[1])
        self.assertIn("chatbridge links --prune", out)

    def test_prune_removes_only_what_points_to_deleted_chats(self):
        self.allow((LEAD, OPS), (GONE_A, GONE_B), (LEAD, GONE_A))
        with core.edit_policy() as policy:
            core.set_alias(policy, "ops", OPS)
            core.set_alias(policy, "old", GONE_B)
        code, out, _ = self.run_cli("links", "--prune")
        self.assertEqual(code, 0)
        self.assertEqual(out.count("removed:"), 3)
        self.assertEqual(self.pairs(), [(LEAD, OPS)])
        self.assertEqual(core.load_policy()["aliases"], {"ops": OPS})
        self.assertIn("Nothing to remove", self.run_cli("links", "--prune")[1])

    def test_prune_refuses_on_a_partial_inventory(self):
        # With the gateway down, a chat that exists would look deleted.
        self.allow((LEAD, OPS))
        self.gw.rows = []
        self.gw.warnings = ["gateway unavailable right now"]
        code, _, err = self.run_cli("links", "--prune")
        self.assertEqual(code, 2)
        self.assertIn("Nothing was removed", err)
        self.assertEqual(self.pairs(), [(LEAD, OPS)])
        self.assertNotIn("deleted chat", self.run_cli("links")[1])

    def test_mode_and_alias(self):
        self.run_cli("mode", "locked")
        self.assertEqual(core.load_policy()["auth_mode"], "locked")
        self.run_cli("alias", "set", "@OPS", "build agent")
        self.assertEqual(core.load_policy()["aliases"], {"ops": OPS})
        self.assertIn("@ops = Build agent", self.run_cli("alias", "list")[1])
        self.assertIn("@ops", self.run_cli("list")[1])
        self.run_cli("alias", "rm", "ops")
        self.assertEqual(core.load_policy()["aliases"], {})


class RequestTests(CliBase):
    def setUp(self):
        super().setUp()
        bridge = self.bridge()
        bridge.send(LEAD, LEGACY, "request one", asker=None)
        bridge.send(OPS, LEAD, "request two", asker=None)

    def test_pending_lists_who_wants_to_talk_to_whom(self):
        _, out, _ = self.run_cli("pending")
        self.assertIn("1. Project coordinator  ->  Docs agent", out)
        self.assertIn("request one", out)
        self.assertIn("chatbridge approve N", out)

    def test_approve_one_and_deny_the_other(self):
        self.assertEqual(self.run_cli("approve", "1", "--both")[0], 0)
        self.assertEqual(self.pairs(), sorted([(LEAD, LEGACY), (LEGACY, LEAD)]))
        self.assertEqual([s["session_id"] for s in self.gw.sent], [LEGACY])
        self.assertEqual(self.run_cli("deny", "1")[0], 0)
        self.assertEqual(outbox.queued("awaiting_auth"), [])
        self.assertIn("No pending authorizations.", self.run_cli("pending")[1])

    def test_approve_once_opens_no_path(self):
        self.run_cli("approve", "all", "--once")
        self.assertEqual((self.pairs(), len(self.gw.sent)), ([], 2))

    def test_bad_number_is_an_error(self):
        code, _, err = self.run_cli("approve", "9")
        self.assertEqual(code, 2)
        self.assertIn("Invalid number", err)

    def test_queue_and_log_show_what_happened(self):
        self.run_cli("approve", "1")
        _, out, _ = self.run_cli("queue")
        self.assertIn("QUEUED", out)
        self.assertIn("DELIVERED", out)
        self.assertIn("delivered", self.run_cli("log")[1])


class DoctorOrphanTests(Base):
    def setUp(self):
        super().setUp()
        real = gateway_module.LiveGateway
        gateway_module.LiveGateway = lambda: self.gw
        self.addCleanup(lambda: setattr(gateway_module, "LiveGateway", real))

    def result(self):
        return {item: (mark, detail) for mark, item, detail in doctor.checks()}.get("links to deleted chats")

    def test_doctor_points_out_paths_to_deleted_chats(self):
        self.allow((LEAD, OPS))
        self.assertEqual(self.result(), (doctor.OK, "none"))
        self.allow((GONE_A, LEAD))
        mark, detail = self.result() or ("", "")
        self.assertEqual(mark, doctor.WARN)
        self.assertIn("chatbridge links --prune", detail)

    def test_doctor_skips_the_check_on_a_partial_inventory(self):
        self.allow((GONE_A, LEAD))
        self.gw.warnings = ["state.db unreadable"]
        self.assertIsNone(self.result())


if __name__ == "__main__":
    unittest.main()
