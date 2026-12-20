"""Packages a release binary into a byte-reproducible archive.

    python3 scripts/package_release.py <name> <binary> <out-dir> <file>...

Every entry gets the same owner (0), permissions and timestamp
(SOURCE_DATE_EPOCH), entries are in a fixed order, and gzip records no name
or time, so the archive depends only on the files' contents. Windows
targets get a .zip, everything else a .tar.gz.
"""

import gzip
import io
import os
import sys
import tarfile
import time
import zipfile


def main() -> None:
    name, binary, out, *docs = sys.argv[1:]
    epoch = int(os.environ["SOURCE_DATE_EPOCH"])
    exe = os.path.basename(binary)
    # (archive path, source path, mode), in a fixed order.
    entries = [(f"{name}/{exe}", binary, 0o755)]
    entries += [(f"{name}/{os.path.basename(d)}", d, 0o644) for d in sorted(docs)]

    if exe.endswith(".exe"):
        path = os.path.join(out, f"{name}.zip")
        stamp = time.gmtime(max(epoch, 315532800))[:6]  # zip cannot go before 1980
        with zipfile.ZipFile(path, "w", zipfile.ZIP_DEFLATED) as z:
            for arc, src, mode in entries:
                info = zipfile.ZipInfo(arc, date_time=stamp)
                info.external_attr = (0o100000 | mode) << 16
                info.create_system = 3
                info.compress_type = zipfile.ZIP_DEFLATED
                with open(src, "rb") as f:
                    z.writestr(info, f.read(), compresslevel=9)
    else:
        path = os.path.join(out, f"{name}.tar.gz")
        buf = io.BytesIO()
        with tarfile.open(fileobj=buf, mode="w", format=tarfile.PAX_FORMAT) as t:
            dir_info = tarfile.TarInfo(name)
            dir_info.type, dir_info.mode, dir_info.mtime = tarfile.DIRTYPE, 0o755, epoch
            t.addfile(dir_info)
            for arc, src, mode in entries:
                with open(src, "rb") as f:
                    data = f.read()
                info = tarfile.TarInfo(arc)
                info.size, info.mode, info.mtime = len(data), mode, epoch
                info.uid = info.gid = 0
                info.uname = info.gname = ""
                t.addfile(info, io.BytesIO(data))
        with open(path, "wb") as f, gzip.GzipFile(
            filename="", mode="wb", fileobj=f, mtime=0, compresslevel=9
        ) as g:
            g.write(buf.getvalue())
    print(path)


if __name__ == "__main__":
    main()
