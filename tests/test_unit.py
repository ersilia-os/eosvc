import hashlib
import json
from pathlib import Path

import boto3
import pytest
from botocore.awsrequest import AWSResponse
from botocore.exceptions import ClientError

from eosvc import cli, commands
from eosvc.s3 import s3_download_path, s3_get_sha256, s3_upload_path, sha256_file

from eosvc.constants import (
    EOSVCError,
    EOSVCNothingFoundError,
    BUCKET_PUBLIC,
    BUCKET_PRIVATE,
    BUCKET_MODELS_PUBLIC,
    BUCKET_MODELS_PRIVATE,
    DATA_ROOT,
    OUTPUT_ROOT,
    MODEL_CHECKPOINTS,
    MODEL_FRAMEWORK_FIT,
)
from eosvc.repo import (
    _normalize_access_value,
    AccessPolicy,
    detect_mode,
    load_access,
    ensure_access_lock,
    find_repo_root,
    normalize_user_path,
    category_for_path,
    artifacts_plan,
)


# ---------------------------------------------------------------------------
# _normalize_access_value
# ---------------------------------------------------------------------------

class TestNormalizeAccessValue:
    def test_public_lowercase(self):
        assert _normalize_access_value("public") == "public"

    def test_private_lowercase(self):
        assert _normalize_access_value("private") == "private"

    def test_uppercase(self):
        assert _normalize_access_value("PUBLIC") == "public"
        assert _normalize_access_value("PRIVATE") == "private"

    def test_whitespace_stripped(self):
        assert _normalize_access_value("  public  ") == "public"

    def test_invalid_raises(self):
        with pytest.raises(EOSVCError):
            _normalize_access_value("open")

    def test_empty_raises(self):
        with pytest.raises(EOSVCError):
            _normalize_access_value("")


# ---------------------------------------------------------------------------
# detect_mode
# ---------------------------------------------------------------------------

class TestDetectMode:
    def test_standard_data_key(self):
        assert detect_mode({"data": "public"}) == "standard"

    def test_standard_output_key(self):
        assert detect_mode({"output": "private"}) == "standard"

    def test_standard_both_keys(self):
        assert detect_mode({"data": "public", "output": "public"}) == "standard"

    def test_model_checkpoints_key(self):
        assert detect_mode({"checkpoints": "public"}) == "model"

    def test_model_fit_key(self):
        assert detect_mode({"fit": "public"}) == "model"

    def test_model_both_keys(self):
        assert detect_mode({"checkpoints": "public", "fit": "public"}) == "model"

    def test_mixed_keys_raises(self):
        with pytest.raises(EOSVCError):
            detect_mode({"data": "public", "checkpoints": "public"})

    def test_empty_dict_returns_standard(self):
        # Should not raise — returns "standard" with a warning
        assert detect_mode({}) == "standard"

    def test_none_returns_standard(self):
        assert detect_mode(None) == "standard"


# ---------------------------------------------------------------------------
# AccessPolicy.bucket_for
# ---------------------------------------------------------------------------

class TestAccessPolicyBucketFor:
    def test_data_public(self):
        p = AccessPolicy(data="public", output="public")
        assert p.bucket_for("data") == BUCKET_PUBLIC

    def test_data_private(self):
        p = AccessPolicy(data="private", output="public")
        assert p.bucket_for("data") == BUCKET_PRIVATE

    def test_output_public(self):
        p = AccessPolicy(data="public", output="public")
        assert p.bucket_for("output") == BUCKET_PUBLIC

    def test_output_private(self):
        p = AccessPolicy(data="public", output="private")
        assert p.bucket_for("output") == BUCKET_PRIVATE

    def test_checkpoints_public_uses_models_bucket(self):
        p = AccessPolicy(checkpoints="public", fit="public")
        assert p.bucket_for("checkpoints") == BUCKET_MODELS_PUBLIC

    def test_checkpoints_private_uses_models_bucket(self):
        p = AccessPolicy(checkpoints="private", fit="public")
        assert p.bucket_for("checkpoints") == BUCKET_MODELS_PRIVATE

    def test_fit_public_uses_models_bucket(self):
        p = AccessPolicy(checkpoints="public", fit="public")
        assert p.bucket_for("fit") == BUCKET_MODELS_PUBLIC

    def test_fit_private_uses_models_bucket(self):
        p = AccessPolicy(checkpoints="public", fit="private")
        assert p.bucket_for("fit") == BUCKET_MODELS_PRIVATE

    def test_unknown_category_raises(self):
        p = AccessPolicy(data="public", output="public")
        with pytest.raises(EOSVCError):
            p.bucket_for("unknown")


# ---------------------------------------------------------------------------
# normalize_user_path — standard mode
# ---------------------------------------------------------------------------

class TestNormalizeUserPathStandard:
    def test_data_root(self):
        assert normalize_user_path("data", "standard") == "data"

    def test_data_with_trailing_slash(self):
        assert normalize_user_path("data/", "standard") == "data/"

    def test_data_subpath(self):
        assert normalize_user_path("data/inputs/file.csv", "standard") == "data/inputs/file.csv"

    def test_output_subpath(self):
        assert normalize_user_path("output/results.csv", "standard") == "output/results.csv"

    def test_leading_slash_stripped(self):
        assert normalize_user_path("/data/file.csv", "standard") == "data/file.csv"

    def test_empty_raises(self):
        with pytest.raises(EOSVCError):
            normalize_user_path("", "standard")

    def test_model_path_in_standard_mode_raises(self):
        with pytest.raises(EOSVCError):
            normalize_user_path("model/checkpoints", "standard")

    def test_invalid_root_raises(self):
        with pytest.raises(EOSVCError):
            normalize_user_path("results/file.csv", "standard")


# ---------------------------------------------------------------------------
# normalize_user_path — model mode
# ---------------------------------------------------------------------------

class TestNormalizeUserPathModel:
    def test_full_checkpoints_path(self):
        assert normalize_user_path("model/checkpoints/run1", "model") == "model/checkpoints/run1"

    def test_full_fit_path(self):
        assert normalize_user_path("model/framework/fit/v1", "model") == "model/framework/fit/v1"

    def test_short_checkpoints_expanded(self):
        assert normalize_user_path("checkpoints/run1", "model") == "model/checkpoints/run1"

    def test_short_fit_expanded(self):
        assert normalize_user_path("fit/v1", "model") == "model/framework/fit/v1"

    def test_checkpoints_root_only(self):
        assert normalize_user_path("checkpoints", "model") == "model/checkpoints"

    def test_fit_root_only(self):
        assert normalize_user_path("fit", "model") == "model/framework/fit"

    def test_empty_raises(self):
        with pytest.raises(EOSVCError):
            normalize_user_path("", "model")

    def test_data_path_in_model_mode_raises(self):
        with pytest.raises(EOSVCError):
            normalize_user_path("data/something", "model")

    def test_invalid_model_subpath_raises(self):
        with pytest.raises(EOSVCError):
            normalize_user_path("model/weights", "model")


# ---------------------------------------------------------------------------
# category_for_path
# ---------------------------------------------------------------------------

class TestCategoryForPath:
    def test_data_category(self):
        assert category_for_path("data/inputs/file.csv", "standard") == "data"

    def test_output_category(self):
        assert category_for_path("output/results.csv", "standard") == "output"

    def test_standard_mode_invalid_raises(self):
        with pytest.raises(EOSVCError):
            category_for_path("model/checkpoints", "standard")

    def test_checkpoints_category(self):
        assert category_for_path("model/checkpoints/run1", "model") == "checkpoints"

    def test_fit_category(self):
        assert category_for_path("model/framework/fit/v1", "model") == "fit"

    def test_model_mode_invalid_raises(self):
        with pytest.raises(EOSVCError):
            category_for_path("data/something", "model")


# ---------------------------------------------------------------------------
# artifacts_plan
# ---------------------------------------------------------------------------

class TestArtifactsPlan:
    def test_standard_mode(self):
        plan = artifacts_plan("standard")
        assert plan == [(DATA_ROOT, "data"), (OUTPUT_ROOT, "output")]

    def test_model_mode(self):
        plan = artifacts_plan("model")
        assert plan == [(MODEL_CHECKPOINTS, "checkpoints"), (MODEL_FRAMEWORK_FIT, "fit")]


# ---------------------------------------------------------------------------
# find_repo_root
# ---------------------------------------------------------------------------

class TestFindRepoRoot:
    def test_finds_in_current_dir(self, tmp_path):
        (tmp_path / "access.json").write_text("{}")
        assert find_repo_root(tmp_path) == tmp_path

    def test_finds_in_parent_dir(self, tmp_path):
        (tmp_path / "access.json").write_text("{}")
        subdir = tmp_path / "subdir" / "nested"
        subdir.mkdir(parents=True)
        assert find_repo_root(subdir) == tmp_path

    def test_raises_when_not_found(self, tmp_path):
        with pytest.raises(EOSVCError):
            find_repo_root(tmp_path)


# ---------------------------------------------------------------------------
# load_access
# ---------------------------------------------------------------------------

class TestLoadAccess:
    def test_standard_access_json(self, tmp_path):
        (tmp_path / "access.json").write_text(
            json.dumps({"data": "public", "output": "private"})
        )
        policy, mode = load_access(tmp_path)
        assert mode == "standard"
        assert policy.data == "public"
        assert policy.output == "private"

    def test_model_access_json(self, tmp_path):
        (tmp_path / "access.json").write_text(
            json.dumps({"checkpoints": "public", "fit": "private"})
        )
        policy, mode = load_access(tmp_path)
        assert mode == "model"
        assert policy.checkpoints == "public"
        assert policy.fit == "private"

    def test_missing_access_json_raises(self, tmp_path):
        with pytest.raises(EOSVCError):
            load_access(tmp_path)

    def test_defaults_to_public_when_key_absent(self, tmp_path):
        (tmp_path / "access.json").write_text(json.dumps({"data": "private"}))
        policy, mode = load_access(tmp_path)
        assert policy.output == "public"


# ---------------------------------------------------------------------------
# ensure_access_lock
# ---------------------------------------------------------------------------

class TestEnsureAccessLock:
    def _std_policy(self):
        return AccessPolicy(data="public", output="public")

    def test_creates_lock_on_first_call(self, tmp_path):
        policy = self._std_policy()
        ensure_access_lock(tmp_path, policy, "standard")
        lock = tmp_path / ".eosvc" / "access.lock.json"
        assert lock.exists()
        data = json.loads(lock.read_text())
        assert data["data"] == "public"
        assert data["mode"] == "standard"

    def test_passes_on_matching_policy(self, tmp_path):
        policy = self._std_policy()
        ensure_access_lock(tmp_path, policy, "standard")
        ensure_access_lock(tmp_path, policy, "standard")  # should not raise

    def test_raises_on_policy_change(self, tmp_path):
        ensure_access_lock(tmp_path, self._std_policy(), "standard")
        changed = AccessPolicy(data="private", output="public")
        with pytest.raises(EOSVCError, match="Access policy change detected"):
            ensure_access_lock(tmp_path, changed, "standard")

    def test_raises_on_mode_change(self, tmp_path):
        ensure_access_lock(tmp_path, self._std_policy(), "standard")
        model_policy = AccessPolicy(checkpoints="public", fit="public")
        with pytest.raises(EOSVCError, match="Access policy change detected"):
            ensure_access_lock(tmp_path, model_policy, "model")

    def test_lock_is_written_atomically(self, tmp_path):
        # Verify no .tmp files are left behind after writing
        policy = self._std_policy()
        ensure_access_lock(tmp_path, policy, "standard")
        tmp_files = list((tmp_path / ".eosvc").glob("*.tmp"))
        assert tmp_files == []


# ---------------------------------------------------------------------------
# s3_download_path: missing prefixes
# ---------------------------------------------------------------------------

class _FakeS3Client:
    """Minimal S3 stub over a fixed inventory of keys and their user metadata."""

    def __init__(self, keys=(), metadata=None):
        self.keys = list(keys)
        self.metadata = dict(metadata or {})
        self.downloaded = []
        self.uploaded = []

    def list_objects_v2(self, Bucket, Prefix, **kwargs):
        contents = [{"Key": k, "Size": 1} for k in self.keys if k.startswith(Prefix)]
        return {"Contents": contents, "IsTruncated": False}

    def download_file(self, bucket, key, dest, Callback=None):
        self.downloaded.append(key)
        Path(dest).write_text("x")

    def upload_file(self, Filename, Bucket, Key, ExtraArgs=None, Callback=None):
        self.uploaded.append((Key, ExtraArgs))
        self.keys.append(Key)
        self.metadata[Key] = dict((ExtraArgs or {}).get("Metadata") or {})

    def head_object(self, Bucket, Key):
        if Key not in self.keys:
            raise ClientError({"Error": {"Code": "404", "Message": "Not Found"}}, "HeadObject")
        return {"Metadata": self.metadata.get(Key, {})}


class TestS3DownloadPathMissing:
    def test_raises_nothing_found_on_empty_prefix(self, tmp_path):
        client = _FakeS3Client()
        with pytest.raises(EOSVCNothingFoundError):
            s3_download_path(client, "bkt", "repo", MODEL_FRAMEWORK_FIT, tmp_path)

    def test_nothing_found_is_an_eosvc_error(self, tmp_path):
        # Subclassing matters: explicit --path downloads must still fail hard.
        client = _FakeS3Client()
        with pytest.raises(EOSVCError):
            s3_download_path(client, "bkt", "repo", MODEL_FRAMEWORK_FIT, tmp_path)

    def test_downloads_when_prefix_has_objects(self, tmp_path):
        client = _FakeS3Client(["repo/model/checkpoints/w.pt"])
        s3_download_path(client, "bkt", "repo", MODEL_CHECKPOINTS, tmp_path)
        assert client.downloaded == ["repo/model/checkpoints/w.pt"]
        assert (tmp_path / "model" / "checkpoints" / "w.pt").exists()


# ---------------------------------------------------------------------------
# cmd_download: bulk downloads skip artifact dirs that are absent in S3
# ---------------------------------------------------------------------------

class _Args:
    def __init__(self, path):
        self.path = path


class TestCmdDownloadBulkSkipsMissing:
    def _model_repo(self, tmp_path, monkeypatch):
        (tmp_path / "access.json").write_text(
            json.dumps({"checkpoints": "public", "fit": "public"})
        )
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(commands, "repo_name", lambda repo_dir: "eos1234")
        return tmp_path

    def test_missing_fit_does_not_raise(self, tmp_path, monkeypatch):
        self._model_repo(tmp_path, monkeypatch)
        client = _FakeS3Client(["eos1234/model/checkpoints/w.pt"])
        monkeypatch.setattr(commands, "s3_for_read", lambda bucket, repo_dir: client)

        commands.cmd_download(_Args("."))  # must not raise

        assert client.downloaded == ["eos1234/model/checkpoints/w.pt"]

    def test_both_missing_does_not_raise(self, tmp_path, monkeypatch):
        self._model_repo(tmp_path, monkeypatch)
        client = _FakeS3Client([])
        monkeypatch.setattr(commands, "s3_for_read", lambda bucket, repo_dir: client)

        commands.cmd_download(_Args("."))  # must not raise

        assert client.downloaded == []

    def test_explicit_missing_path_still_raises(self, tmp_path, monkeypatch):
        self._model_repo(tmp_path, monkeypatch)
        client = _FakeS3Client(["eos1234/model/checkpoints/w.pt"])
        monkeypatch.setattr(commands, "s3_for_read", lambda bucket, repo_dir: client)

        with pytest.raises(EOSVCError):
            commands.cmd_download(_Args("model/framework/fit"))


# ---------------------------------------------------------------------------
# sha256: computed on upload, stored as S3 user metadata, read back with HEAD
# ---------------------------------------------------------------------------

SHA256_ABC = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
SHA256_EMPTY = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"


class TestSha256File:
    def test_known_digest(self, tmp_path):
        f = tmp_path / "abc.txt"
        f.write_bytes(b"abc")
        assert sha256_file(f) == SHA256_ABC

    def test_empty_file(self, tmp_path):
        f = tmp_path / "empty.txt"
        f.write_bytes(b"")
        assert sha256_file(f) == SHA256_EMPTY

    def test_chunked_read_hashes_the_whole_file(self, tmp_path):
        # Several chunks plus a partial one: the digest must cover every byte.
        data = bytes(range(256)) * 41
        f = tmp_path / "blob.bin"
        f.write_bytes(data)
        assert sha256_file(f, chunk_size=1000) == hashlib.sha256(data).hexdigest()

    def test_unreadable_file_raises_eosvc_error(self, tmp_path):
        with pytest.raises(EOSVCError, match="sha256"):
            sha256_file(tmp_path / "missing.csv")


class TestS3UploadPathSha256:
    def test_every_object_gets_its_sha256_as_metadata(self, tmp_path):
        data_dir = tmp_path / "model" / "framework" / "fit" / "training_data" / "data"
        data_dir.mkdir(parents=True)
        (data_dir / "a.csv").write_bytes(b"abc")
        (data_dir / "b.csv").write_bytes(b"")
        client = _FakeS3Client()

        s3_upload_path(client, "bkt", "eos1234", Path("model/framework/fit"), tmp_path)

        prefix = "eos1234/model/framework/fit/training_data/data/"
        assert dict(client.uploaded) == {
            prefix + "a.csv": {"Metadata": {"sha256": SHA256_ABC}},
            prefix + "b.csv": {"Metadata": {"sha256": SHA256_EMPTY}},
        }

    def test_single_file_upload(self, tmp_path):
        (tmp_path / "data").mkdir()
        (tmp_path / "data" / "x.csv").write_bytes(b"abc")
        client = _FakeS3Client()

        s3_upload_path(client, "bkt", "repo", Path("data/x.csv"), tmp_path)

        assert client.uploaded == [("repo/data/x.csv", {"Metadata": {"sha256": SHA256_ABC}})]

    def test_header_name_on_the_wire(self, tmp_path):
        # A real boto3 client, so the transfer manager accepts the ExtraArgs and builds the
        # request; the request is caught before it is sent, so there is no network call.
        client = boto3.client(
            "s3", region_name="us-east-1", aws_access_key_id="x", aws_secret_access_key="y"
        )
        sent = {}

        class _Raw:
            def stream(self, **kwargs):
                yield b""

        def fake_send(request, **kwargs):
            sent.update({k.lower(): v for k, v in request.headers.items()})
            return AWSResponse(request.url, 200, {}, _Raw())

        client.meta.events.register("before-send.s3.PutObject", fake_send)
        (tmp_path / "data").mkdir()
        (tmp_path / "data" / "x.csv").write_bytes(b"abc")

        s3_upload_path(client, BUCKET_PUBLIC, "repo", Path("data/x.csv"), tmp_path)

        value = sent["x-amz-meta-sha256"]
        value = value.decode() if isinstance(value, bytes) else value
        assert value == SHA256_ABC

    def test_file_changed_during_upload_raises(self, tmp_path):
        # The hash is taken first; a write before the upload ends could leave an object
        # that does not match its metadata, so the upload must not pass silently.
        class _Appending(_FakeS3Client):
            def upload_file(self, Filename, Bucket, Key, ExtraArgs=None, Callback=None):
                super().upload_file(Filename, Bucket, Key, ExtraArgs, Callback)
                with open(Filename, "ab") as f:
                    f.write(b"more")

        (tmp_path / "data").mkdir()
        (tmp_path / "data" / "x.csv").write_bytes(b"abc")

        with pytest.raises(EOSVCError, match="changed while it was being uploaded"):
            s3_upload_path(_Appending(), "bkt", "repo", Path("data"), tmp_path)

    def test_file_deleted_during_upload_raises(self, tmp_path):
        class _Deleting(_FakeS3Client):
            def upload_file(self, Filename, Bucket, Key, ExtraArgs=None, Callback=None):
                super().upload_file(Filename, Bucket, Key, ExtraArgs, Callback)
                Path(Filename).unlink()

        (tmp_path / "data").mkdir()
        (tmp_path / "data" / "x.csv").write_bytes(b"abc")

        with pytest.raises(EOSVCError, match="changed while it was being uploaded"):
            s3_upload_path(_Deleting(), "bkt", "repo", Path("data"), tmp_path)


class TestS3GetSha256:
    def test_returns_recorded_value(self):
        client = _FakeS3Client(["repo/data/x.csv"], {"repo/data/x.csv": {"sha256": SHA256_ABC}})
        assert s3_get_sha256(client, "bkt", "repo/data/x.csv") == SHA256_ABC

    def test_returns_none_without_metadata(self):
        # Objects uploaded before eosvc recorded the sha256 have no metadata.
        client = _FakeS3Client(["repo/data/x.csv"])
        assert s3_get_sha256(client, "bkt", "repo/data/x.csv") is None

    def test_missing_object_raises_nothing_found(self):
        with pytest.raises(EOSVCNothingFoundError):
            s3_get_sha256(_FakeS3Client(), "bkt", "repo/data/x.csv")

    def test_other_s3_errors_raise_eosvc_error(self):
        class _Denied(_FakeS3Client):
            def head_object(self, Bucket, Key):
                raise ClientError({"Error": {"Code": "403", "Message": "Forbidden"}}, "HeadObject")

        with pytest.raises(EOSVCError) as excinfo:
            s3_get_sha256(_Denied(), "bkt", "repo/data/x.csv")
        assert not isinstance(excinfo.value, EOSVCNothingFoundError)

    def test_round_trip_with_upload(self, tmp_path):
        (tmp_path / "data").mkdir()
        (tmp_path / "data" / "x.csv").write_bytes(b"abc")
        client = _FakeS3Client()
        s3_upload_path(client, "bkt", "repo", Path("data"), tmp_path)
        assert s3_get_sha256(client, "bkt", "repo/data/x.csv") == sha256_file(
            tmp_path / "data" / "x.csv"
        )


class TestCmdSha256:
    PREFIX = "eos1234/model/framework/fit/training_data/"

    def _model_repo(self, tmp_path, monkeypatch, client):
        (tmp_path / "access.json").write_text(
            json.dumps({"checkpoints": "public", "fit": "public"})
        )
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr(commands, "repo_name", lambda repo_dir: "eos1234")
        monkeypatch.setattr(commands, "s3_for_read", lambda bucket, repo_dir: client)

    def test_prints_sha256sum_lines(self, tmp_path, monkeypatch, capsys):
        keys = [self.PREFIX + "data/a.csv", self.PREFIX + "README.md"]
        client = _FakeS3Client(keys, {k: {"sha256": SHA256_ABC} for k in keys})
        self._model_repo(tmp_path, monkeypatch, client)

        commands.cmd_sha256(_Args("fit/training_data"))

        out = capsys.readouterr().out.splitlines()
        assert out == [
            f"{SHA256_ABC}  model/framework/fit/training_data/data/a.csv",
            f"{SHA256_ABC}  model/framework/fit/training_data/README.md",
        ]

    def test_single_file_path(self, tmp_path, monkeypatch, capsys):
        key = self.PREFIX + "data/a.csv"
        client = _FakeS3Client([key], {key: {"sha256": SHA256_ABC}})
        self._model_repo(tmp_path, monkeypatch, client)

        commands.cmd_sha256(_Args("fit/training_data/data/a.csv"))

        out = capsys.readouterr().out
        assert out == f"{SHA256_ABC}  model/framework/fit/training_data/data/a.csv\n"

    def test_unrecorded_files_go_to_stderr_and_exit_1(self, tmp_path, monkeypatch, capsys):
        recorded, old = self.PREFIX + "data/a.csv", self.PREFIX + "data/old.csv"
        client = _FakeS3Client([recorded, old], {recorded: {"sha256": SHA256_ABC}})
        self._model_repo(tmp_path, monkeypatch, client)

        with pytest.raises(SystemExit) as excinfo:
            commands.cmd_sha256(_Args("fit"))

        assert excinfo.value.code == 1
        captured = capsys.readouterr()
        assert captured.out == f"{SHA256_ABC}  model/framework/fit/training_data/data/a.csv\n"
        err = " ".join(captured.err.split())  # Rich wraps long lines
        assert "No sha256 in S3: model/framework/fit/training_data/data/old.csv" in err
        assert "1 of 2 file(s) have no sha256 in S3" in err

    def test_bulk_path_covers_both_model_folders(self, tmp_path, monkeypatch, capsys):
        ckpt, fit = "eos1234/model/checkpoints/w.pt", self.PREFIX + "data/a.csv"
        metadata = {ckpt: {"sha256": SHA256_EMPTY}, fit: {"sha256": SHA256_ABC}}
        client = _FakeS3Client([ckpt, fit], metadata)
        self._model_repo(tmp_path, monkeypatch, client)

        commands.cmd_sha256(_Args("."))

        out = capsys.readouterr().out.splitlines()
        assert out == [
            f"{SHA256_EMPTY}  model/checkpoints/w.pt",
            f"{SHA256_ABC}  model/framework/fit/training_data/data/a.csv",
        ]

    def test_nothing_found_raises(self, tmp_path, monkeypatch):
        self._model_repo(tmp_path, monkeypatch, _FakeS3Client())
        with pytest.raises(EOSVCNothingFoundError, match="model/framework/fit/training_data"):
            commands.cmd_sha256(_Args("fit/training_data"))

    def test_parser_wires_the_command(self):
        args = cli.build_parser().parse_args(["sha256", "--path", "fit/training_data"])
        assert args.func is commands.cmd_sha256
        assert args.path == "fit/training_data"
        assert cli.build_parser().parse_args(["sha256"]).path == "."
