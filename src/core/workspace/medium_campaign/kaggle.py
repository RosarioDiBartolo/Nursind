"""Official SDK adapter. No client construction at import time. No automatic retries."""
from base64 import b64encode
from hashlib import md5
import inspect
import json
import re
from time import time
from urllib.parse import urlsplit

from core.workspace.medium_campaign.checks import checked, digest, file_info, need
from core.workspace.medium_campaign.results import unpack
from core.workspace.medium_campaign.program import cells


def seconds(value):
    return value.total_seconds() if hasattr(value, "total_seconds") else float(value)


def private_client():
    from kagglesdk import KaggleClient, KaggleCredentials
    base = KaggleClient()
    need(base._http_client._endpoint == "https://api.kaggle.com", "unexpected_endpoint")
    auth = KaggleCredentials.load(base)
    need(auth and not auth.access_token_has_expired(), "credentials_required")
    token = auth.get_access_token()
    need(token, "credentials_required")
    client = KaggleClient(api_token=token)
    need(client._http_client._endpoint == "https://api.kaggle.com", "unexpected_endpoint")
    return client


def cell_hash(blob):
    source = cells(json.loads(blob.source))[1]["source"]
    return digest(source.encode())


class Kaggle:
    def __init__(self, client, plan):
        self.plan = plan
        self.datasets = client.datasets.dataset_api_client
        self.kernels = client.kernels.kernels_api_client
        self.blobs = client.blobs.blob_api_client

    def rpc(self, method, **values):
        request = inspect.signature(method).parameters["request"].annotation()
        plan = self.plan
        for field, value in (("owner_slug", plan["owner"]), ("user_name", plan["owner"]),
                             ("kernel_slug", plan["kernel"]), ("dataset_slug", plan["dataset"])):
            if hasattr(request, field):
                setattr(request, field, value)
        for field, value in values.items():
            need(hasattr(request, field), "sdk_contract")
            setattr(request, field, value)
        return method(request)

    def state(self):
        plan = self.plan
        dataset = self.rpc(self.datasets.get_dataset)
        meta = self.rpc(self.datasets.get_dataset_metadata)
        kernel = self.rpc(self.kernels.get_kernel)
        m = kernel.metadata
        need(dataset.is_private and dataset.owner_ref == plan["owner"] and not meta.error_message
             and meta.info.is_private and not meta.info.collaborators, "dataset_access")
        need(m.id == plan["kernel_id"] and m.slug == plan["kernel"] and m.is_private
             and m.enable_gpu and not m.enable_tpu and m.enable_internet
             and str(m.machine_shape).split(".")[-1] == "NvidiaTeslaT4"
             and list(m.dataset_data_sources) == [plan["owner"]+"/"+plan["dataset"]]
             and not m.competition_data_sources and not m.kernel_data_sources
             and not m.model_data_sources, "notebook_access")
        quota = self.rpc(self.kernels.get_accelerator_quota_statistics).gpu_quota
        reserved = seconds(quota.time_reserved)
        return dict(dataset=dataset.current_version_number, kernel=m.current_version_number,
                    status=str(self.rpc(self.kernels.get_kernel_session_status).status).split(".")[-1],
                    ready=str(self.rpc(self.datasets.get_dataset_status).status).split(".")[-1] == "READY",
                    cell=cell_hash(kernel.blob), reserved=reserved,
                    available=seconds(quota.total_time_allowed)-seconds(quota.time_used)-reserved)

    def verify_files(self, version, files):
        listing = self.rpc(self.datasets.list_dataset_files, dataset_version_number=version)
        names = [f.name for f in listing.dataset_files]
        need(not listing.next_page_token and not listing.error_message
             and sorted(names) == sorted(files), "dataset_inventory")
        for name, info in files.items():
            response = self.rpc(self.datasets.download_dataset_raw, dataset_version_number=version,
                                file_name=name)
            need(response.status_code == 200, "input_download")
            data = response.content
            if file_info(data) != info:
                data = unpack(data, [name], limit=info["size"])[name]
            need(file_info(data) == info, "uploaded_bytes_mismatch")

    def output(self, version, previous=None, *, files=None):
        n = self.plan["dataset_version"] - int(previous is not None)
        need(version == self.plan["kernel_version"] - int(previous is not None), "output_version")
        if previous is not None:
            files = self.plan["previous_files"]
        tags = {name[:-4] for name in files or {} if re.fullmatch(r"[a-f0-9]{32}\.bin", name)}
        need(len(tags) == 2 and set(files) == {f"medium{n}.py", *(t+".bin" for t in tags)}
             and all(files[t+".bin"]["sha256"][:32] == t for t in tags), "output_lanes")
        output = self.rpc(self.kernels.list_kernel_session_output)
        log = output.log if isinstance(output.log, str) else output.log.decode("utf-8")
        matches = re.findall(rf"\bPATR{n}_BUNDLE (medium{n}-[a-f0-9]{{16}}\.zip) (\d+) ([a-f0-9]{{64}})\b", log)
        need(len(matches) == 1, "bundle_log")
        name, size, checksum = matches[0]
        info = dict(name=name, size=int(size), sha256=checksum)
        expected = [name, f"medium{n}.json",
                    *(f"result-{tag}.zip" for tag in tags), *(f"started{n}-{tag}" for tag in tags)]
        need(not output.next_page_token and sorted(f.file_name for f in output.files) == sorted(expected),
             "output_inventory")
        if previous is not None:
            need(info == previous, "previous_output")
        else:
            total = len(self.plan["keys"])
            required = [self.plan["worker"], f"INFO PATR{n}", f"verified input v{n}, script",
                        f"MEDIUM{n} runtime verified, 2 T4", f"MEDIUM{n} weight verified det",
                        f"MEDIUM{n} weight verified rec", f"{total}/{total} 100%"]
            need(all(marker in log for marker in required), "runtime_log")
        response = self.rpc(self.kernels.download_kernel_output, version_number=version, file_path=name)
        need(response.status_code == 200 and file_info(response.content)
             == {k: info[k] for k in ("size", "sha256")}, "bundle_download")
        return info, response.content

    def upload(self, folder, files):
        from kagglesdk.blobs.types.blob_api_service import ApiBlobType
        from kagglesdk.datasets.types.dataset_api_service import ApiCreateDatasetVersionRequestBody, ApiDatasetNewFile
        import requests

        tokens = []
        for name in sorted(files):
            data = checked(folder/name, files[name])
            response = self.rpc(self.blobs.start_blob_upload, type=ApiBlobType.DATASET, name=name,
                                content_length=len(data), last_modified_epoch_seconds=int(time()))
            url = urlsplit(response.create_url)
            need(url.scheme == "https" and url.netloc == "www.googleapis.com" and not url.fragment
                 and response.token, "unsafe_upload")
            result = requests.put(response.create_url, data=data, timeout=75, allow_redirects=False,
                                  headers={"Content-Type": "application/octet-stream"})
            need(result.status_code in (200, 201), "blob_upload")
            hashes = result.headers.get("x-goog-hash", "")
            if "md5=" in hashes:
                value = b64encode(md5(data, usedforsecurity=False).digest()).decode()
                need("md5="+value in [part.strip() for part in hashes.split(",")], "blob_digest")
            item = ApiDatasetNewFile()
            item.token = response.token
            tokens.append(item)
        body = ApiCreateDatasetVersionRequestBody()
        body.files, body.delete_old_versions = tokens, False
        body.version_notes = f"Medium input {self.plan['dataset_version']}"
        result = self.rpc(self.datasets.create_dataset_version, body=body)
        need(not getattr(result, "error", None), "dataset_response")

    def launch(self, entry):
        from kagglesdk.kernels.types.kernels_api_service import KernelExecutionType
        m = self.rpc(self.kernels.get_kernel).metadata
        need(m.id == self.plan["kernel_id"] and m.current_version_number+1 == self.plan["kernel_version"]
             and m.is_private and m.slug == self.plan["kernel"], "launch_target")
        payload = {field: getattr(m, field) for field in (
            "kernel_type", "language", "machine_shape", "docker_image", "category_ids")}
        response = self.rpc(self.kernels.save_kernel, id=m.id, slug=self.plan["owner"]+"/"+m.slug,
                            new_title=m.title, text=entry.decode(), is_private=True, enable_gpu=True,
                            enable_tpu=False, enable_internet=True, session_timeout_seconds=900,
                            dataset_data_sources=[self.plan["owner"]+"/"+self.plan["dataset"]],
                            kernel_execution_type=KernelExecutionType.SAVE_AND_RUN_ALL, **payload)
        need(not response.error and not response.invalid_dataset_sources and not response.invalid_tags
             and response.version_number == self.plan["kernel_version"] and response.kernel_id == m.id,
             "kernel_response")
