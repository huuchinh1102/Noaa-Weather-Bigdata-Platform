import gzip
import importlib.util
import io
import tarfile
import tempfile
import unittest
from pathlib import Path


MODULE_PATH = Path(__file__).resolve().parents[1] / "ingestion" / "download_noaa.py"
SPEC = importlib.util.spec_from_file_location("download_noaa", MODULE_PATH)
download_noaa = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(download_noaa)


def add_member(archive, name, content):
    payload = content.encode("utf-8")
    info = tarfile.TarInfo(name)
    info.size = len(payload)
    archive.addfile(info, io.BytesIO(payload))


class ConsolidationTests(unittest.TestCase):
    def test_consolidates_members_with_one_header(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive_path = root / "2023.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                add_member(archive, "a.csv", "STATION,DATE,TMP\n1,t1,+0010,1\n")
                add_member(archive, "nested/b.csv", "STATION,DATE,TMP\n2,t2,+0020,1\n")

            outputs = download_noaa.consolidate_archive(archive_path, root / "out", 2023, 64)

            self.assertEqual(len(outputs), 1)
            with gzip.open(outputs[0], "rt", encoding="utf-8") as result:
                lines = result.readlines()
            self.assertEqual(lines.count("STATION,DATE,TMP\n"), 1)
            self.assertEqual(len(lines), 3)

    def test_rejects_mismatched_headers(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive_path = root / "2023.tar.gz"
            with tarfile.open(archive_path, "w:gz") as archive:
                add_member(archive, "a.csv", "A,B\n1,2\n")
                add_member(archive, "b.csv", "A,C\n1,2\n")
            with self.assertRaises(ValueError):
                download_noaa.consolidate_archive(archive_path, root / "out", 2023, 64)

    def test_normalizes_variable_nodd_headers(self):
        class Source:
            def get_object(self, Bucket, Key):
                values = {
                    "2023/a.csv": b"STATION,DATE,TMP,AA1\n1,t1,+0010,1,01,0001,0,1\n",
                    "2023/b.csv": b"STATION,DATE,WND\n2,t2,240,1,N,0010,1\n",
                }
                return {"Body": io.BytesIO(values[Key])}

        objects = [
            {"key": "2023/a.csv", "size": 1, "etag": "a"},
            {"key": "2023/b.csv", "size": 1, "etag": "b"},
        ]
        with tempfile.TemporaryDirectory() as directory:
            outputs, rows = download_noaa.consolidate_nodd_objects(
                Source(), objects, Path(directory), 2023, 64, 1
            )
            self.assertEqual(rows, 2)
            with gzip.open(outputs[0], "rt", encoding="utf-8") as result:
                header = next(result)
            self.assertEqual(header.strip().split(","), download_noaa.CANONICAL_COLUMNS)


if __name__ == "__main__":
    unittest.main()
