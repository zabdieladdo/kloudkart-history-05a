"""Ask the OS to drop cached pages of the raw files and the lake, so the next run is cold. Needs no root. Run inside the spark container."""

import os

n = 0
for root in ("/home/jovyan/data/history", "/home/jovyan/lake/warehouse"):
    for d, _, fs in os.walk(root):
        for f in fs:
            fd = os.open(os.path.join(d, f), os.O_RDONLY)
            os.fsync(fd)
            os.posix_fadvise(fd, 0, 0, os.POSIX_FADV_DONTNEED)
            os.close(fd)
            n += 1
print(f"evicted {n} files")
