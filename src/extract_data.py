
import zipfile
from pathlib import Path

# GitHub repository URL
GITHUB_REPO = "https://github.com/placeholder/placeholderrepo/"

# Project root directory
PROJECT_ROOT = Path(__file__).resolve().parent.parent

# Source and destination directories (The zipped and extracted data remains in the same location.)
SOURCE = Path(__file__).resolve().parent / "data"
DESTINATION = SOURCE

# Expected folder structure
EXPECTED_STRUCTURE = """
PROJECT_ROOT/
│
└── src/
    ├── extract_data.py
    └── data/
        ├── bus_od_202608.zip
        ├── bus_od_202609.zip
        └── bus_od_202610.zip
"""

# Validate folder structure
if not SOURCE.is_dir():
    print("\nERROR: Expected folder structure not found!")
    print(f"\nMissing directory: {SOURCE}")
    print("\nPlease ensure your project follows this structure:")
    print(EXPECTED_STRUCTURE)
    print("For the full intended project structure, refer to:")
    print(GITHUB_REPO)
    raise SystemExit(1)

# Three monthly Bus OD downloads
months = ["202608", "202609", "202610"]

for month in months:
    zip_path = SOURCE / f"bus_od_{month}.zip"

    print(f"\nProcessing {zip_path.name}...")

    if not zip_path.exists():
        print(f"WARNING: ZIP file not found: {zip_path}")
        continue

    try:
        with zipfile.ZipFile(zip_path, "r") as archive:

            # Verify ZIP integrity
            bad_file = archive.testzip()

            if bad_file is not None:
                print(f"ERROR: Corrupted file: {bad_file}")
                continue

            # Extract CSV files only
            csv_files = [
                name for name in archive.namelist()
                if name.lower().endswith(".csv")
                and not name.startswith("/")
                and ".." not in Path(name).parts
            ]

            if not csv_files:
                print("WARNING: No CSV files found.")
                continue

            for filename in csv_files:
                source_name = Path(filename).name
                output_name = f"bus_od_{month}_{source_name}"
                output_path = DESTINATION / output_name

                # Skip existing files
                if output_path.exists():
                    print(f"Already exists, skipping: {output_name}")
                    continue

                with archive.open(filename) as source_file:
                    with output_path.open("wb") as destination_file:
                        destination_file.write(source_file.read())

                print(f"Extracted: {output_name}")

    except zipfile.BadZipFile:
        print(f"ERROR: Invalid ZIP file: {zip_path.name}")

print("\nBus OD extraction completed!")
print(f"Output directory: {DESTINATION}")
