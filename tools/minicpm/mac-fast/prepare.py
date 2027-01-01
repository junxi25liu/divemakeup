"""Incremental local validation and Metal build for the pinned model and engine."""
import argparse, hashlib, json, os, platform, subprocess, tempfile, sys
from pathlib import Path
ROOT = Path(__file__).resolve().parent
REV = '2a346dfb9cfb4e173d2292b2b0af7e40d1228d3b'
URL = 'https://github.com/OpenBMB/llama.cpp-omni.git'
MANIFEST = '47b17927b3378c3b09370080e611239a4c7ab8a710565c230fb0fe9991fb1935'
PATCHES = {'dive-omni.patch':'c9e99d8bf99263f0eae0e6461b579d715459cd0cabd801359ea24cb04f99a6d9',
           'dive-audio.patch':'e8f60e77985aca667f2f9be763886770f470c609d4d470ea9e41314c68175d46'}
SRC = {'tools/omni/omni.cpp':'f84cd28bab48d46d3c9c540252def6a377214e6d29aed3ba7030e8aace0a3a37',
       'tools/server/ws_handler.cpp':'5cb4ee3351f9bc5e98c49c79715e7770222283d7da09e0902f716f3bba614889'}
def sha(path):
    h=hashlib.sha256()
    with path.open('rb') as f:
        for b in iter(lambda:f.read(4<<20),b''):h.update(b)
    return h.hexdigest()
def check(path,expected):
    if sha(path)!=expected:raise ValueError('文件校验失败 '+str(path))
def read(path):
    try:
        x=json.loads(path.read_text())
        if isinstance(x,dict):return x
    except (OSError,ValueError):pass
    return {}
def write(path,obj):
    with tempfile.NamedTemporaryFile(mode='w',dir=path.parent,delete=False) as f:
        json.dump(obj,f)
    os.replace(f.name,path)
def identity(path):
    s=path.stat()
    return [str(path.resolve()),s.st_dev,s.st_ino,s.st_size,s.st_mtime_ns,s.st_ctime_ns]
def verify(folder,receipt,force=False):
    m=ROOT/'SHA256SUMS.txt'
    check(m,MANIFEST)
    files={n:h for h,n in map(str.split,m.read_text().splitlines())}
    # The engine discovers components by scanning directories. Reject ambiguous layouts.
    for sub in ['vision','audio','tts','token2wav-gguf']:
        actual={str(p.relative_to(folder)) for p in (folder/sub).glob('*.gguf')}
        if actual!={n for n in files if n.startswith(sub+'/')}:
            raise ValueError('组件缺失或混有多版本，请检查 '+str(folder/sub))
    old={} if force else read(receipt)
    done={}
    hashed=0
    for name,expected in files.items():
        p=folder/name
        before=identity(p)
        item=[expected]+before
        if old.get(name)!=item:
            print('校验',name,flush=True)
            check(p,expected)
            if before!=identity(p):raise ValueError('校验期间文件变化 '+name)
            hashed+=1
        done[name]=item
    write(receipt,done)
    print('权重检查完成，重新计算 %d 个文件，复用 %d 个校验结果'%(hashed,len(files)-hashed))
    return hashed
def choose_window(ram,pressure):
    if pressure>=4 or ram<24*1024**3:return 12
    if pressure>=2 or ram<32*1024**3:return 24
    return 48
def sysctl(name,default):
    try:return int(subprocess.check_output(['sysctl','-n',name],stderr=subprocess.DEVNULL))
    except (OSError,ValueError,subprocess.CalledProcessError):return default
def output(*args):
    return subprocess.check_output(args,text=True).strip()
def run(*args):
    subprocess.run(args,check=True)
def binaries(build):
    folder=build/'bin'
    files=[folder/'llama-omni-server']+sorted(folder.glob('*.dylib'))
    return {p.name:sha(p) for p in files}
def prepare(cache,force):
    for name,h in PATCHES.items():check(ROOT/name,h)
    key={'revision':REV,'patches':PATCHES,'system':platform.mac_ver()[0],
         'arch':platform.machine(),'compiler':output('clang','--version'),
         'sdk':output('xcrun','--show-sdk-version'),'cmake':output('cmake','--version'),
         'recipe':sha(ROOT/'prepare.py')}
    src=cache/'engine'
    build=cache/'build'
    receipt=cache/'build.json'
    server=build/'bin/llama-omni-server'
    old=read(receipt)
    if not force and old.get('key')==key and os.access(server,os.X_OK):
        if old.get('bin')==binaries(build):
            print('使用已校验的 Metal 构建')
            return
        raise ValueError('已缓存的二进制发生变化，请运行 bash start.command --rebuild')
    if not (src/'.git').exists():
        run('git','init','-q',str(src))
    git=['git','-C',str(src)]
    if subprocess.call(git+['cat-file','-e',REV+'^{commit}'],stderr=subprocess.DEVNULL):
        run(*git,'fetch','--depth=1',URL,REV)
    if subprocess.call(git+['rev-parse','--verify','HEAD'],stdout=subprocess.DEVNULL,stderr=subprocess.DEVNULL):
        run(*git,'checkout','--detach',REV)
    if output(*git,'rev-parse','HEAD')!=REV:raise ValueError('缓存的引擎版本不符')
    if not output(*git,'diff','--name-only','HEAD'):
        run(*git,'apply',*[str(ROOT/n) for n in PATCHES])
    run(*git,'diff','--quiet','HEAD','--','.',*[':(exclude)'+n for n in SRC])
    for n,h in SRC.items():check(src/n,h)
    if force and build.exists():
        # Preserve the last build instead of deleting files in the cache.
        backup=Path(tempfile.mkdtemp(dir=cache,prefix='previous-'))
        build.rename(backup/'build')
    run('cmake','-S',str(src),'-B',str(build),'-DCMAKE_BUILD_TYPE=Release','-DGGML_METAL=ON',
        '-DGGML_METAL_EMBED_LIBRARY=ON','-DLLAMA_BUILD_UI=OFF','-DLLAMA_BUILD_APP=OFF',
        '-DLLAMA_BUILD_TESTS=OFF','-DLLAMA_OPENSSL=OFF')
    run('cmake','--build',str(build),'--config','Release','--target','llama-omni-server','-j','6')
    if not os.access(server,os.X_OK):raise ValueError('未找到服务器程序')
    write(receipt,{'key':key,'bin':binaries(build)})
def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--verify',action='store_true')
    parser.add_argument('--rebuild',action='store_true')
    args=parser.parse_args()
    if platform.system()!='Darwin' or platform.machine()!='arm64':raise ValueError('请在 Apple Silicon 原生终端启动')
    cache=Path(os.environ['DIVE_HOME'])
    folder=Path(os.environ['FIT_BASE'])
    verify(folder,cache/'weights.json',args.verify)
    prepare(cache,args.rebuild)
    pressure=sysctl('kern.memorystatus_vm_pressure_level',2)
    ram=sysctl('hw.memsize',0)
    w=int(os.environ.get('DIVE_WINDOW',choose_window(ram,pressure)))
    if w not in (12,24,48):raise ValueError('DIVE_WINDOW 只能为 12、24 或 48')
    (cache/'window').write_text(str(w)+'\n')
    print('内存 %.1f GiB，压力等级 %d，LES 解码窗口 %d'%(ram/1024**3,pressure,w))
if __name__=='__main__':
    os.umask(0o077)
    try:main()
    except (OSError,ValueError,subprocess.CalledProcessError) as e:
        sys.exit(str(e))
