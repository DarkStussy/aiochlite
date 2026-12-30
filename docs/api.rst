API reference
=============

Import the client, result types and exceptions directly from ``aiochlite``.

Client
------

.. autoclass:: aiochlite.AsyncChClient
   :members:
   :exclude-members: fetch_parquet, stream_parquet

Query options
-------------

Pass these options as keyword arguments to query methods.

- ``params`` maps placeholder names to Python values. See :doc:`parameters`.
- ``settings`` maps ClickHouse settings to values for a single request.
- ``external_tables`` maps table names to :class:`aiochlite.ExternalTable` objects.
  See :doc:`external-tables`.
- ``binary_columns`` accepts one column name or a collection of names.
  Use it only with methods that decode rows. See :doc:`binary`.

For inserts, pass ``settings`` directly to :meth:`aiochlite.AsyncChClient.insert`
or :meth:`aiochlite.AsyncChClient.insert_format`.
The other query options apply to reads or statements run with ``execute()``,
subject to the restriction on ``binary_columns``.

Rows and tables
---------------

.. autoclass:: aiochlite.Row
   :members: first

.. autoclass:: aiochlite.ExternalTable

Input and output types
----------------------

- ``InsertRow`` is a dictionary of column names and values or a tuple in column order.
- ``InsertData`` accepts an iterable or async iterable of ``InsertRow`` objects.
- ``ExportFormat`` lists the :doc:`output formats <exports>` accepted by type checkers.

Exceptions
----------

Catch :class:`aiochlite.ChClientError` to handle the exceptions below together.
See :doc:`errors` for retry considerations.

.. autoexception:: aiochlite.ChClientError

.. autoexception:: aiochlite.ChArgumentError
   :show-inheritance:

.. autoexception:: aiochlite.ChTransportError
   :show-inheritance:

.. autoexception:: aiochlite.ChServerError
   :show-inheritance:

.. autoexception:: aiochlite.ChProtocolError
   :show-inheritance:

Deprecated methods
------------------

Both shortcuts will be removed in 2.0.0. See :doc:`exports` for replacements.

.. automethod:: aiochlite.AsyncChClient.fetch_parquet

.. automethod:: aiochlite.AsyncChClient.stream_parquet
