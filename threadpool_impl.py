#!/usr/bin/env python3
"""threadpool_impl - Thread pool with work stealing and futures."""
import threading, queue, time, sys, argparse, random

class Future:
    def __init__(self):
        self._result = None; self._exception = None; self._done = threading.Event()
        self._callbacks = []
    def set_result(self, result):
        self._result = result; self._done.set()
        for cb in self._callbacks: cb(self)
    def set_exception(self, exc):
        self._exception = exc; self._done.set()
        for cb in self._callbacks: cb(self)
    def result(self, timeout=None):
        self._done.wait(timeout)
        if self._exception: raise self._exception
        return self._result
    def done(self): return self._done.is_set()
    def add_callback(self, fn): self._callbacks.append(fn)

class Worker(threading.Thread):
    def __init__(self, pool, worker_id):
        super().__init__(daemon=True)
        self.pool = pool; self.worker_id = worker_id
        self.local_queue = queue.Queue(); self.tasks_done = 0; self.stolen = 0

    def run(self):
        while not self.pool._shutdown:
            task = None
            try: task = self.local_queue.get_nowait()
            except queue.Empty:
                try: task = self.pool._global_queue.get(timeout=0.05)
                except queue.Empty:
                    task = self._steal()
            if task:
                fn, args, kwargs, future = task
                try: future.set_result(fn(*args, **kwargs))
                except Exception as e: future.set_exception(e)
                self.tasks_done += 1

    def _steal(self):
        for w in self.pool._workers:
            if w is self: continue
            try:
                task = w.local_queue.get_nowait()
                self.stolen += 1; return task
            except queue.Empty: continue
        return None

class ThreadPool:
    def __init__(self, num_workers=4):
        self._global_queue = queue.Queue()
        self._shutdown = False; self._workers = []
        for i in range(num_workers):
            w = Worker(self, i); w.start(); self._workers.append(w)

    def submit(self, fn, *args, **kwargs):
        future = Future()
        self._global_queue.put((fn, args, kwargs, future))
        return future

    def map(self, fn, iterable):
        futures = [self.submit(fn, item) for item in iterable]
        return [f.result() for f in futures]

    def shutdown(self, wait=True):
        self._shutdown = True
        if wait:
            for w in self._workers: w.join(timeout=2)

    def stats(self):
        return {"workers": len(self._workers), "pending": self._global_queue.qsize(),
                "per_worker": [{"id": w.worker_id, "done": w.tasks_done, "stolen": w.stolen} for w in self._workers]}

def demo():
    pool = ThreadPool(4)
    def compute(n):
        time.sleep(random.uniform(0.01, 0.05))
        return n * n
    futures = [pool.submit(compute, i) for i in range(50)]
    results = [f.result(timeout=5) for f in futures]
    print(f"Results: {results[:10]}... ({len(results)} total)")
    print(f"Stats: {pool.stats()}")
    mapped = pool.map(lambda x: x**3, range(10))
    print(f"Map: {mapped}")
    pool.shutdown()

def main():
    p = argparse.ArgumentParser(description="Thread pool executor")
    p.add_argument("-w", "--workers", type=int, default=4)
    p.add_argument("--demo", action="store_true")
    args = p.parse_args()
    if args.demo: demo()
    else: p.print_help()

if __name__ == "__main__":
    main()
