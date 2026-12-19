"""Resource sampling and OCR timing summaries for isolated experiments."""
from collections import Counter
from statistics import median, mean
from threading import Event, Thread
from time import monotonic
import math

import psutil


class ResourceSampler:
    """Sample the coordinator and all its descendants (including OCR subprocesses)."""
    def __init__(self, interval=.5):
        self.interval = interval
        self.stop = Event()
        self.process = psutil.Process()
        self.previous = {}
        self.cpu = []
        self.host_cpu = []
        self.peak_rss = 0
        self.samples = 0
        self.last = monotonic()
        self.thread = Thread(target=self._run, daemon=True)

    def _sample(self):
        now = monotonic()
        rss = cpu_delta = 0
        current = {}
        for process in [self.process, *self.process.children(recursive=True)]:
            try:
                with process.oneshot():
                    key = (process.pid, process.create_time())
                    times = process.cpu_times()
                    total = times.user + times.system
                    rss += process.memory_info().rss
                current[key] = total
                if key in self.previous:
                    cpu_delta += max(0, total - self.previous[key])
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                continue
        if self.samples and now > self.last:
            self.cpu.append(100 * cpu_delta / (now - self.last))
            self.host_cpu.append(psutil.cpu_percent())
        else:
            psutil.cpu_percent()
        self.previous, self.last = current, now
        self.peak_rss = max(self.peak_rss, rss)
        self.samples += 1

    def _run(self):
        while not self.stop.wait(self.interval):
            self._sample()

    def __enter__(self):
        self._sample()
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.stop.set()
        self.thread.join()
        self._sample()

    def summary(self):
        return {'sampling_interval_seconds': self.interval, 'samples': self.samples,
                'logical_cpus': psutil.cpu_count(), 'peak_tree_rss_bytes_sampled': self.peak_rss,
                'mean_tree_cpu_percent_of_one_core_sampled': mean(self.cpu) if self.cpu else None,
                'peak_tree_cpu_percent_of_one_core_sampled': max(self.cpu) if self.cpu else None,
                'mean_host_cpu_percent_sampled': mean(self.host_cpu) if self.host_cpu else None}


def summarize_profiles(profiles):
    pages = list(profiles)
    calls = [call for page in pages for call in page['calls']]
    elapsed = sorted(page['elapsed_seconds'] for page in pages)
    phases, parent, child = Counter(), Counter(), Counter()
    for page in pages:
        phases.update(page['phases'])
    for call in calls:
        parent.update(call['phases'])
        child.update(call.get('worker_phases', {}))
    inference = [c['worker_phases']['inference'] for c in calls if 'inference' in c.get('worker_phases', {})]
    return {'ocr_pages_attempted': len(pages), 'ocr_calls': len(calls),
            'failed_calls': sum(c['status'] != 'success' for c in calls),
            'calls_by_purpose': dict(Counter(c['purpose'] for c in calls)),
            'cold_models': sum(c.get('cold_model', False) for c in calls),
            'warm_models': sum(c.get('cold_model') is False for c in calls),
            'page_median_seconds': median(elapsed) if elapsed else None,
            'page_p95_seconds': elapsed[math.ceil(.95 * len(elapsed)) - 1] if elapsed else None,
            'rapidocr_inferences_observed': len(inference),
            'inference_median_seconds': median(inference) if inference else None,
            'inference_p95_seconds': sorted(inference)[math.ceil(.95 * len(inference)) - 1] if inference else None,
            'page_phases_seconds': dict(phases), 'call_phases_seconds': dict(parent),
            'worker_phases_seconds': dict(child)}
