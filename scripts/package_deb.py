"""Turns a Linux release archive into a byte-reproducible .deb.

    python3 scripts/package_deb.py <cmesh-vVERSION-TARGET.tar.gz> <out-dir>

Writes <out-dir>/cmesh-vVERSION-TARGET.deb. The binary and documents come
from the archive, so both downloads hold the same bytes; the systemd unit and
package metadata come from packaging/debian. Like the archive, the result
depends only on its inputs. Needs nothing but Python, on any platform.
"""

import gzip
import hashlib
import io
import os
import re
import sys
import tarfile

HERE = os.path.dirname(os.path.abspath(__file__))
DEBIAN = os.path.join(HERE, "..", "packaging", "debian")
ARCH = {"x86_64-unknown-linux-gnu": "amd64", "aarch64-unknown-linux-gnu": "arm64"}


def gz(data: bytes) -> bytes:
    buf = io.BytesIO()
    with gzip.GzipFile(filename="", mode="wb", fileobj=buf, mtime=0, compresslevel=9) as g:
        g.write(data)
    return buf.getvalue()


def tar(files: "list[tuple[str, bytes, int]]", epoch: int) -> bytes:
    """A .tar.gz of `files` and their parent directories, owned by root."""
    buf = io.BytesIO()
    # USTAR: dpkg does not read every PAX header.
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as t:
        seen = set()

        def add(name: str, mode: int, data: "bytes | None") -> None:
            info = tarfile.TarInfo(name)
            info.mode, info.mtime = mode, epoch
            info.uname = info.gname = "root"
            if data is None:
                info.type = tarfile.DIRTYPE
                t.addfile(info)
            else:
                info.size = len(data)
                t.addfile(info, io.BytesIO(data))

        add("./", 0o755, None)
        for path, data, mode in sorted(files):
            parts = path.split("/")
            for i in range(1, len(parts)):
                parent = "/".join(parts[:i])
                if parent not in seen:
                    seen.add(parent)
                    add(f"./{parent}/", 0o755, None)
            add(f"./{path}", mode, data)
    return gz(buf.getvalue())


def ar(members: "list[tuple[str, bytes]]", epoch: int) -> bytes:
    out = b"!<arch>\n"
    for name, data in members:
        out += f"{name:<16}{epoch:<12}{0:<6}{0:<6}{'100644':<8}{len(data):<10}`\n".encode()
        out += data + b"\n" * (len(data) % 2)
    return out


def glibc(binary: bytes) -> str:
    """The newest glibc symbol version the binary asks for."""
    found = {tuple(map(int, v.split(b"."))) for v in re.findall(rb"\0GLIBC_(2\.\d+)(?=[.\0])", binary)}
    if not found:
        sys.exit("error: no glibc symbol versions in the binary; is it a Linux glibc build?")
    return ".".join(map(str, max(found)))


def debian(name: str) -> bytes:
    with open(os.path.join(DEBIAN, name), "rb") as f:
        return f.read()


def main() -> None:
    archive, out = sys.argv[1:]
    name = os.path.basename(archive)[: -len(".tar.gz")]
    m = re.fullmatch(r"cmesh-v(\d+\.\d+\.\d+)(-[0-9A-Za-z.]+?)?-((?:x86_64|aarch64)-unknown-linux-gnu)", name)
    if not archive.endswith(".tar.gz") or not m:
        sys.exit(f"error: {archive} is not a Linux release archive (cmesh-vVERSION-TARGET.tar.gz)")
    # 1.5.0-rc.1 becomes 1.5.0~rc.1, which Debian sorts before 1.5.0.
    version = m[1] + (m[2] or "").replace("-", "~", 1)

    src = {}
    with tarfile.open(archive) as t:
        epoch = int(t.getmember(f"{name}/cmesh").mtime)
        for member in t.getmembers():
            if member.isfile():
                src[os.path.basename(member.name)] = t.extractfile(member).read()

    doc = "usr/share/doc/computemesh"
    copyright = (
        b"ComputeMesh, https://github.com/Marioiubas/computemesh\n\n"
        b"Licensed under either of the Apache License 2.0 or the MIT license, at\n"
        b"your option. Both texts follow.\n\n"
        + src["LICENSE-MIT"] + b"\n" + b"-" * 72 + b"\n\n" + src["LICENSE-APACHE"]
    )
    files = [
        ("usr/bin/cmesh", src["cmesh"], 0o755),
        ("usr/lib/systemd/system/cmesh-worker.service", debian("cmesh-worker.service"), 0o644),
        ("usr/lib/sysusers.d/computemesh.conf", debian("computemesh.sysusers"), 0o644),
        (f"{doc}/README.md", src["README.md"], 0o644),
        (f"{doc}/changelog.gz", gz(src["CHANGELOG.md"]), 0o644),
        (f"{doc}/copyright", copyright, 0o644),
        (f"{doc}/examples/worker.env", debian("worker.env"), 0o644),
    ]
    fields = {
        "VERSION": version,
        "ARCH": ARCH[m[3]],
        "SIZE": str(sum(-(-len(d) // 1024) for _, d, _ in files)),
        "GLIBC": glibc(src["cmesh"]),
    }
    control = debian("control").decode()
    for k, v in fields.items():
        control = control.replace(f"@{k}@", v)
    md5sums = "".join(f"{hashlib.md5(d).hexdigest()}  {p}\n" for p, d, _ in sorted(files))
    meta = [("control", control.encode(), 0o644), ("md5sums", md5sums.encode(), 0o644)]
    meta += [(s, debian(s), 0o755) for s in ("postinst", "postrm", "prerm")]

    path = os.path.join(out, f"{name}.deb")
    with open(path, "wb") as f:
        f.write(ar([
            ("debian-binary", b"2.0\n"),
            ("control.tar.gz", tar(meta, epoch)),
            ("data.tar.gz", tar(files, epoch)),
        ], epoch))
    print(path)


if __name__ == "__main__":
    main()
