"""Writes the Homebrew formula of a release to standard output.

    python3 scripts/homebrew_formula.py SHA256SUMS > Formula/computemesh.rb

SHA256SUMS is the file attached to the GitHub release. The formula installs
the prebuilt release archives, on macOS and on Linux. See docs/packaging.md.
"""

import re
import sys

URL = "https://github.com/Marioiubas/computemesh/releases/download"
TARGETS = {
    "macos": {"arm": "aarch64-apple-darwin", "intel": "x86_64-apple-darwin"},
    "linux": {"arm": "aarch64-unknown-linux-gnu", "intel": "x86_64-unknown-linux-gnu"},
}


def main() -> None:
    sums, versions = {}, set()
    with open(sys.argv[1]) as f:
        for line in f:
            m = re.fullmatch(r"([0-9a-f]{64})  cmesh-v(\S+?)-((?:x86_64|aarch64)-\S+)\.tar\.gz\n?", line)
            if m:
                sums[m[3]] = m[1]
                versions.add(m[2])
    missing = [t for os_ in TARGETS.values() for t in os_.values() if t not in sums]
    if missing or len(versions) != 1:
        sys.exit(f"error: need one version and every target; versions {sorted(versions)}, missing {missing}")
    version = versions.pop()

    out = [
        "class Computemesh < Formula",
        '  desc "Turn the computers you own into one compute cluster"',
        '  homepage "https://github.com/Marioiubas/computemesh"',
        f'  version "{version}"',
        '  license any_of: ["MIT", "Apache-2.0"]',
        "",
    ]
    for os_, archs in TARGETS.items():
        out.append(f"  on_{os_} do")
        for arch, target in archs.items():
            out += [
                f"    on_{arch} do",
                f'      url "{URL}/v{version}/cmesh-v{version}-{target}.tar.gz"',
                f'      sha256 "{sums[target]}"',
                "    end",
            ]
        out += ["  end", ""]
    out += [
        "  def install",
        '    bin.install "cmesh"',
        "  end",
        "",
        "  test do",
        '    assert_match "cmesh #{version}", shell_output("#{bin}/cmesh --version")',
        "  end",
        "end",
    ]
    print("\n".join(out))


if __name__ == "__main__":
    main()
