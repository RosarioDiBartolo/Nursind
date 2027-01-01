"""Offline SDK contract. Only the request serializers are real. No credentials or HTTP."""
from pathlib import Path
from types import SimpleNamespace
import importlib.util
import json
import tempfile
import unittest
from unittest.mock import Mock, patch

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
                patch("requests.put", return_value=SimpleNamespace(status_code=200, headers={})) as put, \
                tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            files = {}
            for name in ("left.bin", "right.bin", "medium9.py"):
                (root/name).write_bytes(b"fixture")
                files[name] = file_info(b"fixture")
            api.upload(root, files)
            self.assertEqual(put.call_count, 3)
            self.assertFalse(put.call_args.kwargs["allow_redirects"])
            self.assertFalse(calls[-1][1].body.delete_old_versions)
            api.launch(b"fixture")
            self.assertEqual([name for name, _ in calls].count("SaveKernel"), 1)
            self.assertTrue(calls[-1][1].is_private)
            self.assertEqual(calls[-1][1].session_timeout_seconds, 900)
