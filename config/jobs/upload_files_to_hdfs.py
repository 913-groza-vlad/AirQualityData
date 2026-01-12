import argparse
import re
import subprocess
import sys
from pathlib import Path

import pandas as pd

FILENAME_RE = re.compile(
    r"^(?P<pollutant>[a-z0-9]+)_(?P<city>[a-z0-9\-]+)_(?P<year>\d{4})\.xlsx$",
    re.IGNORECASE
)


def run_cmd(cmd: list[str]) -> None:
    """Run a command and raise a helpful error if it fails."""
    res = subprocess.run(cmd, capture_output=True, text=True)
    if res.returncode != 0:
        raise RuntimeError(
            f"Command failed: {' '.join(cmd)}\n"
            f"STDOUT:\n{res.stdout}\n"
            f"STDERR:\n{res.stderr}\n"
        )


def run_hdfs_cmd(args: list[str], namenode_service: str = "namenode") -> None:
    """
    Run an HDFS command inside the namenode container using docker compose exec.
    Example: run_hdfs_cmd(["dfs", "-ls", "/"])
    """
    cmd = ["docker", "compose", "exec", "-T", namenode_service, "hdfs"] + args
    run_cmd(cmd)


def parse_filename(path: Path) -> tuple[str, str, str]:
    """Extract pollutant, city, year from filename like co_cluj_2023.xlsx."""
    m = FILENAME_RE.match(path.name)
    if not m:
        raise ValueError(
            f"File name '{path.name}' does not match pattern '<pollutant>_<city>_<year>.xlsx' "
            f"(example: co_cluj_2023.xlsx)"
        )
    return m.group("pollutant").lower(), m.group("city").lower(), m.group("year")


def convert_xlsx_to_parquet(xlsx_path: Path, parquet_path: Path, sheet_name: str | None = None) -> None:
    """
    Convert one .xlsx file to a single parquet file.

    Notes on pandas behavior:
    - pandas.read_excel(..., sheet_name=None) returns dict[str, DataFrame]
    - pandas.read_excel(..., sheet_name="Sheet1") returns a DataFrame

    This guarantees we end up with a DataFrame before calling .to_parquet().
    """
    excel_obj = pd.read_excel(xlsx_path, sheet_name=sheet_name, engine="openpyxl")

    if isinstance(excel_obj, dict):
        if len(excel_obj) == 0:
            raise ValueError(f"No sheets found in Excel file: {xlsx_path}")

        if sheet_name is None:
            first_sheet_name = next(iter(excel_obj.keys()))
            df = excel_obj[first_sheet_name]
            print(f"INFO: '{xlsx_path.name}' has multiple sheets; using first sheet: '{first_sheet_name}'")
        else:
            raise ValueError(
                f"Expected a single sheet name, but got sheet_name={sheet_name!r} which returned multiple sheets. "
                f"Please pass a single sheet name (e.g. --sheet Sheet1)."
            )
    else:
        df = excel_obj

    # Optional: normalize columns (strip whitespace)
    df.columns = [str(c).strip() for c in df.columns]

    parquet_path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(parquet_path, index=False)
    print(f"Converted to Parquet: {parquet_path}")


def upload_parquet_to_hdfs(
    local_parquet: Path,
    hdfs_path: str,
    namenode_service: str = "namenode",
    dest_container: str = "namenode",
    container_tmp_dir: str = "/tmp/xlsx_upload",
) -> None:
    """
    Upload local parquet file to HDFS using the namenode container.
    Steps:
      1) docker cp local_parquet -> namenode:/tmp/xlsx_upload/<file>
      2) hdfs dfs -mkdir -p <hdfs_dir>
      3) hdfs dfs -put -f /tmp/xlsx_upload/<file> <hdfs_path>
    """
    hdfs_path = hdfs_path.replace("\\", "/")
    hdfs_dir = str(Path(hdfs_path).parent).replace("\\", "/")

    # Ensure temporary directory exists inside the container
    run_cmd(["docker", "compose", "exec", "-T", dest_container, "bash", "-lc", f"mkdir -p {container_tmp_dir}"])

    # Copy parquet into container
    container_file = f"{container_tmp_dir}/{local_parquet.name}"
    # docker cp needs container ID/name, not compose service; use `docker compose ps -q <service>`
    container_id = subprocess.check_output(["docker", "compose", "ps", "-q", dest_container], text=True).strip()
    if not container_id:
        raise RuntimeError(f"Could not resolve container id for service '{dest_container}'. Is it running?")

    run_cmd(["docker", "cp", str(local_parquet), f"{container_id}:{container_file}"])
    print(f"Copied into container: {container_file}")

    # Create HDFS dir and upload
    run_hdfs_cmd(["dfs", "-mkdir", "-p", hdfs_dir], namenode_service=namenode_service)
    run_hdfs_cmd(["dfs", "-put", "-f", container_file, hdfs_path], namenode_service=namenode_service)

    print(f"Uploaded to HDFS: {hdfs_path}")


def main() -> int:
    ap = argparse.ArgumentParser(description="Convert XLSX files to Parquet and upload to HDFS (via namenode container).")
    ap.add_argument("--input_dir", required=True, help="Directory containing .xlsx files (e.g. ./xlsx)")
    ap.add_argument("--hdfs_root", default="/pollutants", help="HDFS root output folder (default: /pollutants)")
    ap.add_argument("--tmp_dir", default="./_tmp_parquet", help="Local temp folder to store parquet before upload")
    ap.add_argument("--sheet", default=None, help="Excel sheet name to read (default: first sheet)")

    ap.add_argument("--namenode_service", default="namenode",
                    help="Docker Compose service name for namenode (default: namenode)")
    ap.add_argument("--container_tmp_dir", default="/tmp/xlsx_upload",
                    help="Temp directory in the namenode container to hold parquet before HDFS upload")

    args = ap.parse_args()

    input_dir = Path(args.input_dir)
    tmp_dir = Path(args.tmp_dir)
    hdfs_root = args.hdfs_root.rstrip("/")

    if not input_dir.exists() or not input_dir.is_dir():
        print(f"ERROR: input_dir '{input_dir}' does not exist or is not a directory.", file=sys.stderr)
        return 1

    xlsx_files = sorted(input_dir.glob("*.xlsx"))
    if not xlsx_files:
        print(f"No .xlsx files found in {input_dir}", file=sys.stderr)
        return 1

    print(f"Found {len(xlsx_files)} XLSX files in {input_dir}")

    # Quick pre-flight check: namenode container reachable and hdfs command works
    try:
        run_hdfs_cmd(["dfs", "-ls", "/"], namenode_service=args.namenode_service)
    except Exception as e:
        print(
            f"ERROR: Cannot run HDFS commands inside service '{args.namenode_service}'.\n"
            f"- Is Hadoop running? (docker compose up -d)\n"
            f"- Is the service name correct?\n\n"
            f"Details:\n{e}",
            file=sys.stderr
        )
        return 1

    for xlsx_path in xlsx_files:
        pollutant, city, year = parse_filename(xlsx_path)

        # Local parquet output
        local_parquet = tmp_dir / pollutant / f"{city}_{year}.parquet"

        # Desired HDFS output path
        hdfs_path = f"{hdfs_root}/{pollutant}/{city}_{year}.parquet"

        convert_xlsx_to_parquet(xlsx_path, local_parquet, sheet_name=args.sheet)
        upload_parquet_to_hdfs(
            local_parquet,
            hdfs_path,
            namenode_service=args.namenode_service,
            dest_container=args.namenode_service,
            container_tmp_dir=args.container_tmp_dir,
        )

    return 0


if __name__ == "__main__":
    raise SystemExit(main())