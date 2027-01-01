"""Official SDK adapter. No client construction at import time. No automatic retries."""
from base64 import b64encode
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from hashlib import md5
import inspect
import json
import re
from time import time
from urllib.parse import urlsplit

from core.workspace.medium_campaign.checks import Hold, checked, digest, file_info, need, previous_worker, worker_name
from core.workspace.medium_campaign.results import unpack
from core.workspace.medium_campaign.program import cells


def seconds(value):
    return value.total_seconds() if hasattr(value, "total_seconds") else float(value)


@contextmanager
def _stage(name):
    """Only fixed phase names and validated HTTP status codes may cross the child boundary."""
    try:
        yield
    except Hold:
        raise
    except Exception as exc:
        code = getattr(getattr(exc, "response", None), "status_code", None)
        suffix = f"_http_{code}" if type(code) is int and 400 <= code <= 599 else "_failed"
        raise Hold(name + suffix) from None


def _session(auth, owner, minimum, *, renew_session=False):
    # SDK get_access_token() can refresh and save. This path must never update a profile.
    need(auth is not None and auth.get_username() == owner, "credentials_owner")
    expiration = getattr(auth, "_access_token_expiration", None)
    token = getattr(auth, "_access_token", None)
    need(isinstance(expiration, datetime) and expiration.utcoffset() is not None,
         "credentials_expiry_unknown")
    need(isinstance(token, str) and token.strip(), "credentials_required")
    before = datetime.now(timezone.utc)
    if expiration > before + timedelta(seconds=minimum) and not auth.access_token_has_expired():
        return token
    need(renew_session is True, "credentials_expiring")
    # One official request only. Never retry a failed RPC or pass a token between processes.
    with _stage("renew_session"):
        fresh = auth.generate_access_token(expiration_duration=timedelta(minutes=15))
    elapsed = (datetime.now(timezone.utc) - before).total_seconds()
    need(type(fresh.expires_in) is int and minimum + max(0, elapsed) < fresh.expires_in <= 900,
         "credentials_duration")
    need(isinstance(fresh.token, str) and fresh.token.strip() and fresh.token != token,
         "credentials_required")
    return fresh.token


def private_client(*, owner, minimum, renew_session=False):
    from kagglesdk import KaggleClient, KaggleCredentials
    base = KaggleClient()
    need(base._http_client._endpoint == "https://api.kaggle.com", "unexpected_endpoint")
    with _stage("credentials"):
        auth = KaggleCredentials.load(base)
        token = _session(auth, owner, minimum, renew_session=renew_session)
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

    def no_successor(self, version):
        """A missing explicit successor is useful only between positive, private owner checks."""
        from requests.exceptions import HTTPError
        dataset = self.rpc(self.datasets.get_dataset)
        seen = list(dataset.versions)
        numbers = [v.version_number for v in seen]
        need(dataset.owner_ref == self.plan["owner"] and dataset.is_private
             and dataset.current_version_number == version and numbers
             and len(numbers) == len(set(numbers)) and max(numbers) == version
             and all(str(v.status).split(".")[-1].upper() == "READY" for v in seen), "dataset_frontier")
        try:
            self.rpc(self.datasets.list_dataset_files, dataset_version_number=version + 1)
        except HTTPError as exc:
            need(exc.response is not None and exc.response.status_code == 404, "successor_unproven")
            return
        need(False, "successor_exists")

    def output(self, version, previous=None, *, files=None):
        n = self.plan["dataset_version"] - int(previous is not None)
        need(version == self.plan["kernel_version"] - int(previous is not None), "output_version")
        if previous is not None:
            files = self.plan["previous_files"]
        tags = {name[:-4] for name in files or {} if re.fullmatch(r"[a-f0-9]{32}\.bin", name)}
        worker = previous_worker(self.plan) if previous is not None else worker_name(self.plan)
        need(len(tags) == 2 and set(files) == {worker, *(t+".bin" for t in tags)}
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
        for index, name in enumerate(sorted(files), 1):
            data = checked(folder/name, files[name])
            with _stage(f"reserve_blob_{index}"):
                response = self.rpc(self.blobs.start_blob_upload, type=ApiBlobType.DATASET, name=name,
                                    content_length=len(data), last_modified_epoch_seconds=int(time()))
            url = urlsplit(response.create_url)
            need(url.scheme == "https" and url.netloc == "www.googleapis.com" and not url.fragment
                 and response.token, "unsafe_upload")
            with _stage(f"put_blob_{index}"):
                result = requests.put(response.create_url, data=data, timeout=75, allow_redirects=False,
                                      headers={"Content-Type": "application/octet-stream"})
                result.raise_for_status()
            need(result.status_code in (200, 201), f"put_blob_{index}_rejected")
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
        if self.plan.get("separated"):
            # A late predecessor while uploading blobs must stop registration.
            with _stage("verify_before_registration"):
                self.no_successor(self.plan["dataset_version"] - 1)
        with _stage("register_dataset"):
            result = self.rpc(self.datasets.create_dataset_version, body=body)
        need(not getattr(result, "error", None), "dataset_response")

    def launch(self, entry):
        from kagglesdk.kernels.types.kernels_api_service import KernelExecutionType
        m = self.rpc(self.kernels.get_kernel).metadata
        need(m.id == self.plan["kernel_id"] and m.current_version_number+1 == self.plan["kernel_version"]
             and m.is_private and m.slug == self.plan["kernel"], "launch_target")
        payload = {field: getattr(m, field) for field in (
            "kernel_type", "language", "machine_shape", "docker_image", "category_ids")}
        if self.plan.get("separated"):
            with _stage("verify_before_launch"):
                self.no_successor(self.plan["dataset_version"])
        with _stage("register_notebook"):
            response = self.rpc(self.kernels.save_kernel, id=m.id, slug=self.plan["owner"]+"/"+m.slug,
                                new_title=m.title, text=entry.decode(), is_private=True, enable_gpu=True,
                                enable_tpu=False, enable_internet=True, session_timeout_seconds=900,
                                dataset_data_sources=[self.plan["owner"]+"/"+self.plan["dataset"]],
                                kernel_execution_type=KernelExecutionType.SAVE_AND_RUN_ALL, **payload)
        need(not response.error and not response.invalid_dataset_sources and not response.invalid_tags
             and response.version_number == self.plan["kernel_version"] and response.kernel_id == m.id,
             "kernel_response")
