#!/usr/bin/env bash
# download_data.sh
# Downloads the bronze source files from Google Drive into data/bronze/.
# Requires: pip install gdown
#
# Usage: bash download_data.sh

set -euo pipefail


FOLDER_ID="1Cbri8mbyBQX1KL0u-XDKREVkZSg--ZEF"
DEST="data/bronze"

echo "Checking for gdown..."
if ! command -v gdown &> /dev/null; then
    echo "gdown not found — installing..."
    pip install gdown --quiet
fi

echo "Creating $DEST..."
mkdir -p "$DEST"

echo "Downloading bronze data from Google Drive..."
gdown --folder "https://drive.google.com/drive/folders/${FOLDER_ID}" \
      --output "$DEST" \
      --remaining-ok

echo ""
echo "Done. Files in $DEST:"
ls -lh "$DEST"
