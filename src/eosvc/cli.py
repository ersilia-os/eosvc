import argparse

from eosvc.commands import cmd_config, cmd_delete, cmd_download, cmd_sha256, cmd_upload, cmd_view
from eosvc.constants import EOSVCError
from eosvc.logger import logger


def build_parser():
  p = argparse.ArgumentParser(prog="eosvc", description="Ersilia Version Control (S3)")
  sub = p.add_subparsers(dest="cmd", required=True)

  p_cfg = sub.add_parser("config", help="Write AWS credentials to ~/.eosvc/.env")
  p_cfg.add_argument("--access-key-id", required=True)
  p_cfg.add_argument("--secret-access-key", required=True)
  p_cfg.add_argument("--session-token", default=None)
  p_cfg.add_argument("--region", default=None)
  p_cfg.add_argument("--default-region", default=None)
  p_cfg.set_defaults(func=cmd_config)

  p_dl = sub.add_parser("download", help="Download a file/folder from S3 by relative path")
  p_dl.add_argument(
    "--path",
    required=True,
    help="Relative path within the repo (e.g. data/, output/results.csv). Use '.' to download all managed directories.",
  )
  p_dl.set_defaults(func=cmd_download)

  p_ul = sub.add_parser("upload", help="Upload a file/folder to S3 by relative path")
  p_ul.add_argument(
    "--path",
    required=True,
    help="Relative path within the repo (e.g. data/, output/results.csv). Use '.' to upload all managed directories.",
  )
  p_ul.set_defaults(func=cmd_upload)

  p_view = sub.add_parser("view", help="View S3 folder structure for a path")
  p_view.add_argument(
    "--path",
    default=".",
    help="Relative path to inspect. Defaults to '.' (all managed directories).",
  )
  p_view.add_argument(
    "--max-depth",
    type=int,
    default=None,
    help="Limit tree depth; folders deeper than this are collapsed to a rollup. Default: unlimited.",
  )
  p_view.set_defaults(func=cmd_view)

  p_sha = sub.add_parser(
    "sha256",
    help="Print the sha256 recorded in S3 for each remote file under a path (no download)",
  )
  p_sha.add_argument(
    "--path",
    default=".",
    help="Relative path to inspect (e.g. fit/training_data/data). Defaults to '.' (all managed directories).",
  )
  p_sha.set_defaults(func=cmd_sha256)

  p_del = sub.add_parser(
    "delete", help="Delete a file/folder from S3 by relative path (remote only)"
  )
  p_del.add_argument(
    "--path",
    required=True,
    help="Relative path within the repo to delete remotely (e.g. data/, output/results.csv). Use '.' to delete all managed directories.",
  )
  p_del.add_argument(
    "--yes",
    action="store_true",
    help="Skip the interactive confirmation (the destructive warning is still shown). Required for non-interactive use.",
  )
  p_del.add_argument(
    "--max-depth",
    type=int,
    default=None,
    help="Limit the depth of the deletion preview tree; deeper folders are collapsed to a rollup.",
  )
  p_del.set_defaults(func=cmd_delete)

  return p


def main():
  parser = build_parser()
  args = parser.parse_args()
  try:
    args.func(args)
  except EOSVCError as e:
    logger.error(str(e))
    raise SystemExit(2)
  except KeyboardInterrupt:
    logger.error("Interrupted.")
    raise SystemExit(130)


if __name__ == "__main__":
  main()
