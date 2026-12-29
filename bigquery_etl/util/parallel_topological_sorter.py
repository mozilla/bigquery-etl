"""Threaded TopologialSorter."""

import multiprocessing
import sys
from copy import deepcopy
from graphlib import TopologicalSorter
from typing import Dict, Set


class ParallelTopologicalSorter:
    """TopologicalSorter that processes sorted items concurrently."""

    def __init__(
        self,
        dependencies: Dict[str, Set[str]],
        parallelism: int = 8,
        with_follow_up=False,
    ):
        """Initialize."""
        self.dependencies = deepcopy(dependencies)
        self.parallelism = parallelism
        # Python 3.14 made forkserver the Linux default; workers rely on fork inheriting
        # runtime state (e.g. impersonation), whatever entry point started bqetl.
        self._ctx = (
            multiprocessing.get_context("fork")
            if sys.platform == "linux"
            else multiprocessing.get_context()
        )

        manager = self._ctx.Manager()
        self.visited = manager.dict({dep: False for dep, _ in dependencies.items()})
        self.with_follow_up = with_follow_up

    def _worker(
        self, task_queue, finalized_tasks_queue, followup_queue, visited_map, callback
    ):
        while True:
            item = task_queue.get()
            callback(item, followup_queue)
            if item in visited_map:
                visited_map[item] = True
            finalized_tasks_queue.put(item)
            task_queue.task_done()

    def map(self, callback):
        """Sort and process dependencies."""
        task_queue = self._ctx.JoinableQueue()
        finalized_tasks_queue = self._ctx.JoinableQueue()
        processes = []

        if self.with_follow_up:
            followup_queue = self._ctx.Queue()
        else:
            followup_queue = None

        for _ in range(self.parallelism):
            process = self._ctx.Process(
                target=self._worker,
                args=(
                    task_queue,
                    finalized_tasks_queue,
                    followup_queue,
                    self.visited,
                    callback,
                ),
                daemon=True,
            )
            process.start()
            processes.append(process)

        # pallel sorting and processing
        ts = TopologicalSorter(self.dependencies)
        ts.prepare()

        while ts.is_active():
            # queue task to process
            for task in ts.get_ready():
                task_queue.put(task)

            # task done
            task = finalized_tasks_queue.get()
            ts.done(task)
            finalized_tasks_queue.task_done()

        task_queue.join()
        finalized_tasks_queue.join()

        # followup items cannot be added to the topological sorter after prepare() is called
        # processing them here sequentially
        if followup_queue:
            while not followup_queue.empty():
                follow_up_item = followup_queue.get()
                callback(follow_up_item, followup_queue)

        # check that all dependencies have been processed
        for task, _ in self.visited.items():
            assert self.visited[task]
