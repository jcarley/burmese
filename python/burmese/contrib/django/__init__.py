"""Burmese's task dashboard in the Django admin.

Add ``"burmese.contrib.django"`` to ``INSTALLED_APPS`` and run ``migrate``:
the admin gets a Burmese > Tasks page. It reads the queues and task records
through ``burmese._native``, never Redis directly.
"""
