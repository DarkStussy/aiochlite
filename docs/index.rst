aiochlite
=========

aiochlite is an asyncio client for ClickHouse over HTTP. It uses
``aiohttp`` to send queries, stream results and insert data from Python
iterators.

Start with :doc:`installation` and the :doc:`quickstart`. The first query
uses ClickHouse's built-in ``numbers()`` function, so you can run it without
creating a table.

Common tasks
------------

- :doc:`Choose between named rows, tuples and single values <reading>`.
- :doc:`Insert a batch from a generator <inserts>`.
- :doc:`Join a query with local data <external-tables>`.
- :doc:`Write a Parquet file in chunks <exports>`.
- :doc:`Read a String column as bytes <binary>`.
- :doc:`Look up a client method or exception <api>`.

The examples use the client from the quickstart. Run snippets containing
``await`` or ``async for`` inside the same ``async with`` block unless they
create their own client.

.. toctree::
   :caption: Getting started
   :maxdepth: 1
   :hidden:

   installation
   quickstart

.. toctree::
   :caption: User guide
   :maxdepth: 1
   :hidden:

   connections
   reading
   inserts
   parameters
   external-tables
   streaming
   exports
   errors

.. toctree::
   :caption: Data types
   :maxdepth: 1
   :hidden:

   types
   binary
   nested

.. toctree::
   :caption: Reference
   :maxdepth: 1
   :hidden:

   api
   performance
   contributing
   changelog
