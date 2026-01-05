import json
import os

class MetadataManager:
    """
    Handles reading and writing metadata about processed files
    for incremental batch ETL.
    """

    def __init__(self, metadata_path: str):
        self.metadata_path = metadata_path

        # Ensure the folder exists before writing JSON
        metadata_dir = os.path.dirname(self.metadata_path)
        if metadata_dir and not os.path.exists(metadata_dir):
            os.makedirs(metadata_dir, exist_ok=True)

        # If metadata file does NOT exist, create an empty one
        if not os.path.exists(self.metadata_path):
            self._write_metadata({"processed_files": []})

    def _read_metadata(self) -> dict:
        """Internal helper: read metadata file into a dictionary."""
        with open(self.metadata_path, "r") as f:
            return json.load(f)

    def _write_metadata(self, data: dict):
        """Internal helper: write dictionary to metadata JSON."""
        with open(self.metadata_path, "w") as f:
            json.dump(data, f, indent=4)

    def get_processed_files(self):
        """Return the list of already processed files."""
        return self._read_metadata().get("processed_files", [])

    def update_processed_files(self, new_files: list):
        """Add newly processed files to metadata."""
        metadata = self._read_metadata()
        metadata["processed_files"].extend(new_files)
        self._write_metadata(metadata)

    def filter_new_files(self, all_files: list) -> list:
        """
        Return only files that have NOT yet been processed.
        Compares base_names to avoid path issues.
        """
        processed = set(self.get_processed_files())
        return [f for f in all_files if os.path.basename(f) not in processed]


