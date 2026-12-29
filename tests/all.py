"""Every test file at once, four at a time: python tests/all.py"""
import glob
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor

HERE = os.path.dirname(os.path.abspath(__file__))


def run(name):
    began = time.monotonic()
    done = subprocess.run([sys.executable, '-m', 'unittest', 'discover', HERE, '-p', name],
                          stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, errors='replace')
    print(f'{name}: {time.monotonic() - began:.0f} s\n{done.stdout.strip()}\n', flush=True)
    return done.returncode       # unittest also fails a file without tests


if __name__ == '__main__':
    names = [os.path.basename(path) for path in glob.glob(os.path.join(HERE, 'test_*.py'))]
    names.sort(key=lambda name: name != 'test_month.py')        # the longest first, so that nothing waits for it
    with ThreadPoolExecutor(4) as pool:
        failed = [name for name, code in zip(names, pool.map(run, names)) if code]
    sys.exit(f"Failed: {', '.join(failed)}" if failed else 0)
