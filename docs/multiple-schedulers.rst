Multiple schedulers
###################

You can run as many jobs from a single scheduler as you wish.
However, for larger installations it might be desirable to have multiple schedulers.
This is supported:

.. code-block:: python

    import time
    import schedule

    def fooJob():
        print("Foo")

    def barJob():
        print("Bar")

    # Create a new scheduler
    scheduler1 = schedule.Scheduler()

    # Add jobs to the created scheduler
    scheduler1.every().hour.do(fooJob)
    scheduler1.every().hour.do(barJob)

    # Create as many schedulers as you need
    scheduler2 = schedule.Scheduler()
    scheduler2.every().second.do(fooJob)
    scheduler2.every().second.do(barJob)

    while True:
        # run_pending needs to be called on every scheduler
        scheduler1.run_pending()
        scheduler2.run_pending()
        time.sleep(1)

Job ownership and scheduler lifecycle
-------------------------------------

When a process keeps several same-typed objects (for example one object per
warehouse) and each object runs its own timers, pass the owning object (or the
bound method itself) to :meth:`Job.do` via the ``owner`` argument:

.. code-block:: python

    import schedule

    class Warehouse:
        def __init__(self, warehouse_id):
            self.scheduler = schedule.Scheduler(name=warehouse_id)

        def start(self):
            self.scheduler.every(10).seconds.do(
                self.sync_inventory, owner=self.sync_inventory
            )

        def sync_inventory(self):
            ...

        def stop(self):
            self.scheduler.close()

This gives you the following guarantees:

* **Stable identity.** Reading ``self.sync_inventory`` creates a new bound
  method wrapper on every access, but repeated registrations of the same
  owner / method / arguments are idempotent: the existing active plan is
  returned and no extra schedule is created.
* **Reset after failure stays flat.** Calling ``do(..., replace=True)``
  cancels the previous plan and registers the replacement in place, so the
  number of active plans never grows.
* **Old rounds never run again.** :meth:`Scheduler.clear` and
  :meth:`Scheduler.close` bump the scheduler's *generation*; jobs from an
  older generation (or from a closed scheduler) are stale and can never be
  picked up again.
* **Retired instances free themselves.** Owners are referenced weakly, so
  garbage-collected instances are pruned on the next
  :meth:`Scheduler.run_pending` scan instead of occupying scan budget after
  a rolling restart.

Operational requests can inspect every plan and match it to its owner and
current state (``pending``, ``scheduled``, ``due`` or ``stale``):

.. code-block:: python

    for info in scheduler.get_registrations():
        print(info["name"], info["owner"], info["status"], info["next_run"])

    print(scheduler.metrics)
    # {'scheduler': 'A', 'generation': 1, 'closed': False,
    #  'total': 2, 'active': 2, 'stale': 0,
    #  'owners': {'Warehouse#140...': 2}}
