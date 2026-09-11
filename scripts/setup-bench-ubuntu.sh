#!/usr/bin/env bash
# Ubuntu 22.04/24.04. Does not change the system RocksDB; installs a pinned
# library under a private prefix. Installs official stable Go privately if needed.
set -euo pipefail
sudo apt-get update
sudo apt-get install -y build-essential cmake pkg-config curl ca-certificates python3 libsnappy-dev zlib1g-dev libbz2-dev liblz4-dev libzstd-dev libsqlite3-dev sysstat
if [[ -x "$HOME/.local/opt/go-bench/bin/go" ]]; then export PATH="$HOME/.local/opt/go-bench/bin:$PATH"; fi
VERSION=$(go env GOVERSION 2>/dev/null || true)
if [[ ! "$VERSION" =~ go1\.([0-9]+) ]] || (( BASH_REMATCH[1] < 23 )); then
  # Official manifest supplies both the archive name and SHA-256. No system Go is removed.
  python3 - <<'PYGO'
import hashlib,json,pathlib,platform,shutil,tarfile,tempfile,urllib.request
arch={'x86_64':'amd64','aarch64':'arm64'}.get(platform.machine())
if not arch: raise SystemExit('Unsupported Linux architecture')
releases=json.load(urllib.request.urlopen('https://go.dev/dl/?mode=json',timeout=60))
r=next(r for r in releases if r['stable'])
f=next(f for f in r['files'] if f['os']=='linux' and f['arch']==arch and f['kind']=='archive')
root=pathlib.Path.home()/'.local/opt'; root.mkdir(parents=True,exist_ok=True)
dest=root/r['version']; link=root/'go-bench'
if not dest.exists():
 with tempfile.TemporaryDirectory(dir=root) as d:
  archive=pathlib.Path(d)/'go.tar.gz'
  with urllib.request.urlopen('https://go.dev/dl/'+f['filename'],timeout=120) as src,archive.open('wb') as out:
   shutil.copyfileobj(src,out)
  h=hashlib.sha256()
  with archive.open('rb') as src:
   for block in iter(lambda:src.read(1024*1024),b''): h.update(block)
  if h.hexdigest()!=f['sha256']: raise SystemExit('Go archive checksum mismatch')
  with tarfile.open(archive) as tar: tar.extractall(d)
  (pathlib.Path(d)/'go').rename(dest)
if link.is_symlink(): link.unlink()
if link.exists(): raise SystemExit(f'Refusing to replace existing directory {link}')
link.symlink_to(dest,target_is_directory=True)
print('Installed',r['version'],'at',link)
PYGO
  export PATH="$HOME/.local/opt/go-bench/bin:$PATH"
fi
PREFIX=${ROCKSDB_PREFIX:-"$HOME/.local/opt/rocksdb-10.10.1"}
if [[ -f "$PREFIX/lib/pkgconfig/rocksdb.pc" ]]; then
  echo "Using existing $PREFIX (verify pkg-config version before running)"
  exit 0
fi
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT
curl --fail --location --retry 3 https://github.com/facebook/rocksdb/archive/refs/tags/v10.10.1.tar.gz -o "$WORK/rocksdb.tar.gz"
tar -xzf "$WORK/rocksdb.tar.gz" -C "$WORK"
# One build worker by default: leave memory headroom on a 2-vCPU/8-GB server.
cmake -S "$WORK/rocksdb-10.10.1" -B "$WORK/build" \
  -DCMAKE_BUILD_TYPE=Release -DCMAKE_INSTALL_PREFIX="$PREFIX" -DCMAKE_INSTALL_LIBDIR=lib \
  -DPORTABLE=ON -DROCKSDB_BUILD_SHARED=ON -DWITH_TESTS=OFF -DWITH_BENCHMARK_TOOLS=OFF \
  -DWITH_TOOLS=OFF -DWITH_CORE_TOOLS=OFF -DWITH_GFLAGS=OFF \
  -DWITH_SNAPPY=ON -DWITH_LZ4=ON -DWITH_ZLIB=ON -DWITH_ZSTD=ON -DWITH_BZ2=ON
cmake --build "$WORK/build" --parallel "${BUILD_JOBS:-1}"
cmake --install "$WORK/build"
echo "Installed RocksDB at $PREFIX"
echo 'Next: bash scripts/bench.sh build'
