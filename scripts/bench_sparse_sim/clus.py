import time, redis, resource, logging, sys
from bsimvis.app.services.cluster_service import cluster_service as S

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
import cProfile, pstats

pr = cProfile.Profile()
t = time.time()
pr.enable()
r = S.run_clustering("RansomLookSamples", algo="weighted_cosine")
pr.disable()
print(
    "function clustering",
    round(time.time() - t, 1),
    "s ->",
    str(r)[:200],
    "peak MB",
    resource.getrusage(resource.RUSAGE_SELF).ru_maxrss // 1024,
)
pstats.Stats(pr).sort_stats("cumtime").print_stats("bsimvis", 22)
