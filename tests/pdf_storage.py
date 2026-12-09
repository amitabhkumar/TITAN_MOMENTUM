"""Verified on-disk PDF test double exposing the same link shape as Google Drive."""
from hashlib import sha256

from titan.render.pdf_delivery import LocalPdfStorage


class DriveLinkPdfStorage(LocalPdfStorage):
    def __init__(self, base_dir):
        super().__init__(base_dir)
        self._paths = {}

    def _reference(self, filename):
        file_id = sha256(filename.encode()).hexdigest()
        self._paths[file_id] = self.base_dir / filename
        return file_id, f"https://drive.google.com/file/d/{file_id}/view"

    def write_pdf_bytes(self, filename, data):
        super().write_pdf_bytes(filename, data)
        return self._reference(filename)

    def read_pdf_bytes(self, file_id):
        return self._paths[file_id].read_bytes()

    def find_pdf(self, filename):
        return self._reference(filename) if (self.base_dir / filename).is_file() else None
