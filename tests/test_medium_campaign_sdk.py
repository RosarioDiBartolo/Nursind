"""Offline SDK contract. Only the request serializers are real. No credentials or HTTP."""
from contextlib import redirect_stdout
from datetime import datetime, timedelta, timezone
from io import StringIO
from pathlib import Path
from time import sleep
from types import SimpleNamespace
import importlib.util
import json
import sys
import unittest
from unittest.mock import Mock, patch

from core.workspace.medium_campaign import child, kaggle, ledger, stages
from core.workspace.medium_campaign.checks import Hold, digest, file_info
from core.workspace.medium_campaign.kaggle import Kaggle


class SDKTest(unittest.TestCase):
    def setUp(self):
        self.plan = dict(owner="fixture", dataset="test", kernel="control", kernel_id=71,
                         dataset_version=9, kernel_version=5, worker="b"*64, keys=["a", "b"])
        self.meta = SimpleNamespace(slug="control", id=71, current_version_number=4, is_private=True,
                                    enable_gpu=True, enable_internet=True, enable_tpu=False,
                                    dataset_data_sources=["fixture/test"], kernel_data_sources=[],
                                    competition_data_sources=[], model_data_sources=[], title="Control",
                                    machine_shape="NvidiaTeslaT4", kernel_type="notebook", language="python",
                                    docker_image="", category_ids=[])
        self.kernel = SimpleNamespace(metadata=self.meta, blob=SimpleNamespace(
            source=json.dumps({"cells": [{"cell_type": "markdown", "source": "test"},
                                         {"cell_type": "code", "source": "sealed"}]})))

    def test_denies_multiple_sources_public_kernel_and_collaborators(self):
        client = Mock()
        adapter = Kaggle(client, self.plan)
        settings = SimpleNamespace(is_private=True, owner_ref="fixture", current_version_number=8)
        access = SimpleNamespace(info=SimpleNamespace(is_private=True, collaborators=[]), error_message="")
        quota = SimpleNamespace(gpu_quota=SimpleNamespace(time_reserved=0, time_used=10, total_time_allowed=920))
        calls = {adapter.datasets.get_dataset: settings, adapter.datasets.get_dataset_metadata: access,
                 adapter.kernels.get_kernel: self.kernel, adapter.kernels.get_accelerator_quota_statistics: quota,
                 adapter.kernels.get_kernel_session_status: SimpleNamespace(status="KernelWorkerStatus.COMPLETE"),
                 adapter.datasets.get_dataset_status: SimpleNamespace(status="DatasetStatus.READY")}
        adapter.rpc = calls.__getitem__
        self.assertEqual(adapter.state()["available"], 910)
        for obj, attr, bad in [(settings, "is_private", False), (access.info, "collaborators", ["other"]),
                               (self.meta, "is_private", False), (self.meta, "model_data_sources", ["other"]),
                               (self.meta, "dataset_data_sources", ["fixture/test", "another"])]:
            with patch.object(obj, attr, bad), self.assertRaises(Hold):
                adapter.state()

    def test_log_and_download_are_independent(self):
        adapter = Kaggle(Mock(), self.plan)
        name = "medium9-0123456789abcdef.zip"
        raw = b"payload"
        log = (f"{self.plan['worker']} INFO PATR9 verified input v9, script MEDIUM9 runtime verified, 2 T4 "
               "MEDIUM9 weight verified det MEDIUM9 weight verified rec 2/2 100% "
               f"PATR9_BUNDLE {name} {len(raw)} {digest(raw)}")
        tags = ["a"*32, "b"*32]
        manifest = {t+".bin": {"sha256": t*2} for t in tags}
        manifest["medium9.py"] = file_info(b"script")
        expected = [name, "medium9.json", *(f"result-{t}.zip" for t in tags),
                    *(f"started9-{t}" for t in tags)]
        files = [SimpleNamespace(file_name=f) for f in expected]
        listing = SimpleNamespace(next_page_token=None, files=files, log=log)
        download = SimpleNamespace(content=raw, status_code=200)
        adapter.rpc = Mock(side_effect=[listing, download])
        info = {"name": name, **file_info(raw)}
        self.assertEqual(adapter.output(5, files=manifest), (info, raw))
        self.assertEqual(adapter.rpc.call_args.kwargs["version_number"], 5)
        self.assertEqual(adapter.rpc.call_args.kwargs["file_path"], name)
        prior = Kaggle(Mock(), dict(self.plan, kernel_version=6, dataset_version=10,
                                   previous_files=manifest))
        prior.rpc = Mock(side_effect=[listing, download])
        self.assertEqual(prior.output(5, info), (info, raw))
        for invalid in [[], files[:1], files[:-1], files+files[:1], files[:-1]+files[:1],
                        files[:-1]+[SimpleNamespace(file_name="started9-"+"c"*32)]]:
            with patch.object(listing, "files", invalid):
                adapter.rpc = Mock(return_value=listing)
                with self.assertRaisesRegex(Hold, "output_inventory"):
                    adapter.output(5, files=manifest)
                self.assertEqual(adapter.rpc.call_count, 1)
        for modified in (log+"\n"+log, "", log.replace("T4", "cpu")):
            listing.log = modified
            adapter.rpc = Mock(return_value=listing)
            with self.assertRaises(Hold):
                adapter.output(5, files=manifest)

    @unittest.skipUnless(importlib.util.find_spec("kagglesdk"), "requires system SDK interpreter")
    def test_local_sdk_request_contract(self):
        from kagglesdk import KaggleClient
        client = KaggleClient()
        calls = []

        def intercept(_service, method, request, _reply):
            request.to_json()
            calls.append((method, request))
            if method == "StartBlobUpload":
                return SimpleNamespace(create_url="https://www.googleapis.com/upload", token="synthetic")
            if method == "GetKernel":
                return self.kernel
            if method == "SaveKernel":
                return SimpleNamespace(version_number=5, kernel_id=71, error="", invalid_dataset_sources=[],
                                       invalid_tags=[])
            if method == "CreateDatasetVersion":
                return SimpleNamespace(error="")
            raise AssertionError("Unexpected call")

        api = Kaggle(client, self.plan)
        with patch.object(client._http_client, "call", side_effect=intercept), \
                patch("requests.put", return_value=Mock(status_code=200, headers={})) as put, \
                patch.object(kaggle, "checked", return_value=b"fixture"):
            root = Path("unused")
            files = dict.fromkeys(("left.bin", "right.bin", "medium9.py"), file_info(b"fixture"))
            api.upload(root, files)
            self.assertEqual(put.call_count, 3)
            self.assertFalse(put.call_args.kwargs["allow_redirects"])
            self.assertFalse(calls[-1][1].body.delete_old_versions)
            api.launch(b"fixture")
            self.assertEqual([name for name, _ in calls].count("SaveKernel"), 1)
            self.assertTrue(calls[-1][1].is_private)
            self.assertEqual(calls[-1][1].session_timeout_seconds, 900)
            error = RuntimeError("private request")
            error.response = SimpleNamespace(status_code=401)
            for name, pos in (("reserve_blob_2", 1), ("put_blob_2", 2), ("register_dataset", 3)):
                starts = [SimpleNamespace(create_url="https://www.googleapis.com/upload", token="fake")] * pos
                api.rpc = Mock(side_effect=[*starts, error])
                put.reset_mock()
                put.side_effect = [put.return_value, error] if pos == 2 else None
                with self.assertRaisesRegex(Hold, "^"+name+"_http_401$"):
                    api.upload(root, files)
                self.assertEqual(put.call_count, pos)
                self.assertEqual(api.rpc.call_count, pos + int(pos != 2))


class SessionTest(unittest.TestCase):
    def setUp(self):
        self.sdk = Mock()
        self.sdk.KaggleClient.return_value._http_client._endpoint = "https://api.kaggle.com"
        self.auth = self.sdk.KaggleCredentials.load.return_value
        self.auth.get_username.return_value = "fixture"
        self.auth.access_token_has_expired.return_value = False
        self.auth._access_token = "fake"
        self.auth._access_token_expiration = datetime.now(timezone.utc) - timedelta(seconds=1)
        self.auth.generate_access_token.return_value = SimpleNamespace(token="fresh", expires_in=900)
        synthetic = patch.dict(sys.modules, {"kagglesdk": self.sdk})
        synthetic.start()
        self.addCleanup(synthetic.stop)

    def tearDown(self):
        for attr in ("save", "get_access_token", "refresh_access_token"):
            getattr(self.auth, attr).assert_not_called()

    def test_expiry_and_owner_guards_before_any_refresh(self):
        for attr, value in (("_access_token_expiration", None), ("_access_token_expiration", datetime(2000, 1, 1)),
                            ("_access_token", ""), ("get_username", Mock(return_value="other"))):
            with patch.object(self.auth, attr, value), self.assertRaises(Hold):
                kaggle.private_client(owner="fixture", minimum=660, renew_session=True)
        for seconds in (-60, 0, 660, 720):
            self.auth._access_token_expiration = datetime.now(timezone.utc) + timedelta(seconds=seconds)
            if seconds <= 660:
                with self.assertRaisesRegex(Hold, "credentials_expiring"):
                    kaggle.private_client(owner="fixture", minimum=660)
            else:
                kaggle.private_client(owner="fixture", minimum=660, renew_session=True)
                self.sdk.KaggleClient.assert_called_with(api_token="fake")
        self.auth.generate_access_token.assert_not_called()

    def test_scoped_refresh_checks_duration_and_never_saves_or_retries(self):
        fresh = self.auth.generate_access_token.return_value
        for duration in (660, -1, True, 900.1, 901, None):
            with patch.object(fresh, "expires_in", duration), self.assertRaisesRegex(Hold, "credentials_duration"):
                kaggle.private_client(owner="fixture", minimum=660, renew_session=True)
        for token in ("fake", "", None):
            with patch.object(fresh, "token", token), self.assertRaisesRegex(Hold, "credentials_required"):
                kaggle.private_client(owner="fixture", minimum=660, renew_session=True)
        self.auth.generate_access_token.reset_mock()
        kaggle.private_client(owner="fixture", minimum=660, renew_session=True)
        self.auth.generate_access_token.assert_called_once_with(expiration_duration=timedelta(minutes=15))
        self.sdk.KaggleClient.assert_called_with(api_token="fresh")
        self.auth.generate_access_token.side_effect = RuntimeError("sensitive content")
        with self.assertRaisesRegex(Hold, "^renew_session_failed$"):
            kaggle.private_client(owner="fixture", minimum=660, renew_session=True)
        self.assertEqual(self.auth.generate_access_token.call_count, 2)

    def test_refusal_precedes_each_durable_intent_and_mutating_rpc(self):
        for action, start in (("upload", "prepared"), ("launch", "uploaded")):
            row = {"history": [start], "plan": {"owner": "fixture"}}
            approval = dict(intent=stages.ticket(row), owner_only=True, no_active_events=True,
                            persistence_checked=True)
            self.auth._access_token_expiration = datetime.now(timezone.utc) + timedelta(seconds=600)
            with patch.object(ledger, "load", return_value=[row]), patch.object(ledger, "advance") as advance, \
                    patch.object(stages.local, "revalidate"), self.assertRaisesRegex(Hold, "credentials_expiring"):
                stages.attempt(None, None, [row], action, approval, child._dispatch, Mock())
            advance.assert_not_called()
            self.assertEqual(row["history"], [start])
            self.auth.generate_access_token.assert_not_called()

    def test_cli_renewal_explicit_for_remote_action_only_and_heartbeat(self):
        from core.pipeline.progress import progress_operation
        from core.workspace.medium_campaign import cli

        def delayed(*args, **kwargs):
            self.assertTrue(kwargs["renew_session"])
            sleep(0.06)
            raise Hold("credentials_expiring")

        row = dict(history=["upload_attempted"], plan=dict(number=1, keys=["synthetic"]))
        for options in ([], ["--verbose"], ["--json"]):
            buf = StringIO()
            with patch.object(cli, "setup_logging"), patch.object(cli, "run_lease"), \
                    patch.object(ledger, "load", return_value=[row]), patch.object(child, "call", side_effect=delayed), \
                    patch.object(cli, "progress_operation", side_effect=lambda *a, **_: progress_operation(*a, interval=.01)), \
                    self.assertLogs(level="INFO") as logs, redirect_stdout(buf):
                self.assertEqual(cli.main(["resume", "--renew-session", *options]), 1)
            self.assertIn("heartbeat", " ".join(logs.output))
            self.assertIn("esito=hold", " ".join(logs.output))
            self.assertIn("credentials_expiring", buf.getvalue())
            self.assertEqual(len(buf.getvalue().splitlines()), 1)
            if "--json" in options:
                self.assertEqual(json.loads(buf.getvalue())["status"], "hold")
        with self.assertRaisesRegex(Hold, "renew_session_action"):
            cli.run(SimpleNamespace(action="status", renew_session=True), root=Path.cwd())
