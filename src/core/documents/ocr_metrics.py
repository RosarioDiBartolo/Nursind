"""Shared resource sampling and OCR metrics for operational and benchmark runs."""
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


def distribution(values):
    """Nearest-rank tail percentiles; empty measurements remain unavailable."""
    values = sorted(values)
    if not values:
        return dict(count=0, mean=None, p50=None, p95=None, p99=None, min=None, max=None, total=0)
    return dict(count=len(values), mean=mean(values), p50=median(values),
                p95=values[math.ceil(.95 * len(values)) - 1],
                p99=values[math.ceil(.99 * len(values)) - 1],
                min=values[0], max=values[-1], total=sum(values))


def _phase_distributions(records, key):
    phases = {}
    for record in records:
        for name, value in record.get(key, {}).items():
            if value is not None:
                phases.setdefault(name, []).append(value * 1000)
    return {name: distribution(values) for name, values in sorted(phases.items())}


def summarize_profiles(profiles, *, wall_seconds=None):
    pages = list(profiles)
    calls = [call for page in pages for call in page['calls']]
    elapsed = [page['elapsed_seconds'] for page in pages]
    totals = [Counter() for _ in range(3)]
    for page in pages:
        totals[0].update(page['phases'])
    for call in calls:
        totals[1].update(call['phases'])
        totals[2].update(call.get('worker_phases', {}))
    inference = [c['worker_phases']['inference'] for c in calls if 'inference' in c.get('worker_phases', {})]
    latency = distribution(elapsed)
    infer = distribution(inference)
    successful = sum(p['status'] == 'success' for p in pages)
    purpose = {name: distribution(c['elapsed_seconds']*1000 for c in calls if c['purpose'] == name)
               for name in sorted({c['purpose'] for c in calls})}
    return {'schema': 'ocr-profile.v2', 'ocr_pages_attempted': len(pages),
            'ocr_pages_succeeded': successful, 'ocr_pages_failed': len(pages)-successful,
            'ocr_calls': len(calls), 'failed_calls': sum(c['status'] != 'success' for c in calls),
            'timeout_calls': sum(bool(c.get('timeout')) for c in calls),
            'timeout_pages': sum(bool(p.get('timeout')) for p in pages),
            'calls_by_purpose': dict(Counter(c['purpose'] for c in calls)),
            'calls_by_engine': dict(Counter(c['engine'] for c in calls)),
            'cold_models': sum(c.get('cold_model', False) for c in calls),
            'warm_models': sum(c.get('cold_model') is False for c in calls),
            'cold_worker_inference_ms': distribution(c['worker_phases']['inference']*1000 for c in calls if c.get('cold_model') is True and 'inference' in c.get('worker_phases', {})),
            'warm_worker_inference_ms': distribution(c['worker_phases']['inference']*1000 for c in calls if c.get('cold_model') is False and 'inference' in c.get('worker_phases', {})),
            'page_median_seconds': latency['p50'], 'page_p95_seconds': latency['p95'],
            'rapidocr_inferences_observed': len(inference),
            'inference_median_seconds': infer['p50'], 'inference_p95_seconds': infer['p95'],
            'page_phases_seconds': dict(totals[0]), 'call_phases_seconds': dict(totals[1]),
            'worker_phases_seconds': dict(totals[2]),
            'page_latency_ms': distribution(v*1000 for v in elapsed),
            'call_latency_ms': distribution(c['elapsed_seconds']*1000 for c in calls),
            'inferences_per_page': distribution(len(p['calls']) for p in pages),
            'orientation_attempts': sum(p.get('orientation_attempts', 0) for p in pages),
            'regional_attempts': sum(p.get('regional_attempts', 0) for p in pages),
            'regional_cache_hits': sum(p.get('regional_cache_hits',0) for p in pages),
            'table_groups_skipped': sum(p.get('table_groups_skipped',0) for p in pages),
            'movement_columns_skipped': sum(p.get('movement_columns_skipped',0) for p in pages),
            'latency_by_purpose_ms': purpose,
            'page_phases_ms': _phase_distributions(pages, 'phases'),
            'call_phases_ms': _phase_distributions(calls, 'phases'),
            'worker_phases_ms': _phase_distributions(calls, 'worker_phases'),
            'engine_stages_ms': _phase_distributions(calls, 'engine_stages_seconds'),
            'wall_seconds': wall_seconds, 'ocr_pages_per_second': successful/wall_seconds if wall_seconds and wall_seconds > 0 else None,
            'ocr_pages_per_minute': successful*60/wall_seconds if wall_seconds and wall_seconds > 0 else None,
            'slowest_pages': [{k: p.get(k) for k in ('document_id', 'page_no', 'elapsed_seconds', 'inferences', 'status')}
                              for p in sorted(pages, key=lambda p:p['elapsed_seconds'], reverse=True)[:20]],
            'measurement_notes': ['Phases may be nested or overlap and cannot be summed as wall time.',
                                  'Response wait includes remote computation; missing engine stages are not zero.',
                                  'Resource metrics are sampled, not exact peaks.']}


