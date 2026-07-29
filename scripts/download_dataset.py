"""
Download the Olist Brazilian E-Commerce dataset from Kaggle.

Requirements:
  - Kaggle account at https://www.kaggle.com
  - An API token saved at ~/.kaggle/access_token
    (Windows: %USERPROFILE%\\.kaggle\\access_token)
    Get one at https://www.kaggle.com/settings/api -> "Generate New Token"
    (legacy ~/.kaggle/kaggle.json or the KAGGLE_API_TOKEN env var also work)

Usage:
  python scripts/download_dataset.py
"""

import os
import subprocess
import sys
from pathlib import Path


def check_kaggle_credentials():
    """Check that some form of Kaggle API credential is available."""
    home = Path.home()
    access_token = home / ".kaggle" / "access_token"
    legacy_json = home / ".kaggle" / "kaggle.json"
    env_token = os.environ.get("KAGGLE_API_TOKEN")

    if access_token.exists() or legacy_json.exists() or env_token:
        return

    print("ERROR: Kaggle API credentials not found.")
    print("Expected one of:")
    print(f"  - {access_token}")
    print(f"  - {legacy_json}")
    print("  - KAGGLE_API_TOKEN environment variable")
    print("\nTo fix:")
    print("  1. Go to https://www.kaggle.com/settings/api")
    print("  2. Click 'Generate New Token' and copy the token (starts with KGAT_)")
    print(f"  3. Save it to: {access_token}")
    sys.exit(1)


def download_dataset():
    check_kaggle_credentials()

    output_dir = Path("data/raw")
    output_dir.mkdir(parents=True, exist_ok=True)

    dataset = "olistbr/brazilian-ecommerce"
    print(f"Downloading dataset: {dataset}")
    print(f"Output directory:    {output_dir.absolute()}\n")

    try:
        result = subprocess.run(
            [
                "kaggle", "datasets", "download",
                "-d", dataset,
                "-p", str(output_dir),
                "--unzip",
            ],
            check=False,
        )
    except FileNotFoundError:
        print("ERROR: 'kaggle' CLI not found. Install it with: pip install kaggle")
        sys.exit(1)

    if result.returncode != 0:
        print("\nDownload failed. See the error above.")
        sys.exit(result.returncode)

    print("\nDownload complete. Files:")
    csv_files = sorted(output_dir.glob("*.csv"))
    if not csv_files:
        print("  No CSV files found - check the output directory.")
    for f in csv_files:
        size_mb = f.stat().st_size / (1024 * 1024)
        print(f"  {f.name:<55} {size_mb:6.1f} MB")


if __name__ == "__main__":
    download_dataset()
