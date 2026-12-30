from pathlib import Path


BUCKET_PUBLIC = "eosvc-public"
BUCKET_PRIVATE = "eosvc-private"
BUCKET_MODELS_PUBLIC = "eosvc-models-public"
BUCKET_MODELS_PRIVATE = "eosvc-models-private"

DATA_ROOT = "data"
OUTPUT_ROOT = "output"

MODEL_ROOT = "model"
MODEL_CHECKPOINTS = "model/checkpoints"
MODEL_FRAMEWORK_FIT = "model/framework/fit"

# S3 user metadata key that holds the sha256 of every file eosvc uploads. S3 serves it
# as the x-amz-meta-sha256 header, so the hash can be read without downloading the file.
SHA256_METADATA_KEY = "sha256"

EOSVC_META_DIR = ".eosvc"
ACCESS_LOCK_FILE = "access.lock.json"

EOSVC_HOME_DIR = Path.home() / ".eosvc"
EOSVC_HOME_ENV = EOSVC_HOME_DIR / ".config"


class EOSVCError(RuntimeError):
  """Base exception raised for all eosvc errors."""

  pass


class EOSVCNothingFoundError(EOSVCError):
  """Raised when a download path matches no objects in S3.

  A subclass of EOSVCError so callers that do not care about the distinction keep
  treating it as a plain failure. Bulk operations catch it specifically to skip
  artifact directories that a repo does not use.
  """

  pass
