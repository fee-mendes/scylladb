.. highlight:: cql

.. _import-statement:

IMPORT
^^^^^^

The ``IMPORT`` statement loads CSV files that are on the disk of a node into an existing table:

.. code-block::

   import_statement: IMPORT INTO `table_name` FROM `string` ( ',' `string` )*
                   : [ WITH `option` '=' `value` ( AND `option` '=' `value` )* ]

For instance:

.. code-block:: cql

   IMPORT INTO shop.orders FROM 'orders.csv';

   IMPORT INTO shop.orders FROM 'daily/orders-*.csv', 'fixes.csv'
     WITH delimiter = ';' AND nulls = 'delete' AND max_rejected_rows = 100;

The node reads the files, and the replicas write the SSTables of the table directly from their rows. The rows don't pass
through the memtables or the commitlog. This differs from the ``COPY`` command of :doc:`cqlsh </cql/cqlsh>`, which reads
a file on the client and writes each of its rows with CQL.

The files are in ``import_directory``, which is set in ``scylla.yaml``, on the node that receives the statement. The first
line of each has the names of the columns. All primary key columns must be there; others can be missing.

The statement checks that the first file fits the table, starts a task, and returns the ID of the task in the column
``task_id`` without waiting for it. A node runs one load at a time and queues the others. The table ``system.imports``
shows the state of the loads of all nodes, their errors and their results. Loads that ended are removed after 7 days. Only
the node that runs a load knows its progress while it runs:

.. code-block:: cql

   SELECT state, progress, rows, error FROM system.imports WHERE task_id = 0ab14d19-4ee8-4b0b-a6b3-3b2c2c3c0d2c;

The task can also be followed, waited for and aborted on that node with
:doc:`nodetool tasks </operating-scylla/nodetool-commands/tasks/index>`.

Options
.......

===================== ================ ===============================================================================
Option                Default          Description
===================== ================ ===============================================================================
``delimiter``         ``,``            The character between the fields. The default for ``.tsv`` files is a tab.
``nulls``             ``keep``         What a null in the file does to a value that is already in the table: ``keep``
                                       leaves it there, ``delete`` deletes it.
``max_rejected_rows`` ``0``            How many rows that don't fit the table to skip before the load fails.
===================== ================ ===============================================================================

Format
......

* Rows end with a line feed, or a carriage return and a line feed. Empty lines are skipped.
* A field in double quotes can contain the delimiter, line breaks and, written twice, double quotes.
* An empty field is a null. An empty field in quotes is an empty string.
* Values are written as in CQL, without quotes. Blobs are hexadecimal digits without ``0x``.
* Collections, tuples, user-defined types and vectors are written as JSON, as in ``INSERT JSON``. They usually need quotes:
  ``1,"[1, 2]","{""street"": ""Main St"", ""zip"": 12}"``. The value replaces the earlier one as a whole, also if the column
  isn't frozen.
* A row can be up to about 128 KiB long. A longer one is rejected, or fails the load.

Several files
.............

A statement can name several files, and the last part of a path can have the wildcards ``*``, ``?`` and ``[...]``. Neither
``*`` nor ``?`` matches a ``.`` at the start of a name. A ``\`` makes the character after it stand for itself, as in
``data\?.csv``. The names are resolved when the statement runs: files added later are not loaded, and a pattern that matches
nothing is an error. A load has at most 10,000 files.

The files are loaded one after another, in the order of the statement. The files that a wildcard matches are loaded in the
order of their names, compared as bytes: ``10.csv`` comes before ``9.csv``, and ``B.csv`` before ``a.csv``. A file that is
named twice is loaded once, at its first place. The rows of each file have a timestamp one microsecond newer than those of
the file before, so a row in a later file wins over the same row in an earlier one. Name the files so that the order is the
right one, for example with zero-padded numbers or ISO dates.

``system.imports`` shows the files in ``files``, in this order, and how many are done in ``files_done``. ``statistics`` has the
totals, and those of each file in ``per_file``. ``max_rejected_rows`` counts the rejected rows of all files.

Only the first file is checked before the statement returns. Another one that doesn't fit the table, or can't be read, fails the
load when its turn comes, and the files before it stay loaded.

Restarts and crashes
....................

Once ``IMPORT`` has returned, the load survives a restart or crash of the node. It continues when the node is up again, with
the same task ID. The file is read again, but tablets that were complete aren't written again.

The result is the same as without the interruption: the rows keep the timestamp of the first start, so whatever was written or
deleted since then is still newer.

The files must not change until the load has ended. The load fails if it finds that a file changed while it was loaded.

A load fails for good if the node crashes five times in a row while running it, without completing any tablet in between.

Rejected rows
.............

A row is rejected if it can't be written to the table: a value doesn't fit the type of its column, a key column has no value,
or the row has the wrong number of fields. Up to ``max_rejected_rows`` rows are skipped, and the next one fails the load.
Each skipped row is recorded in ``system_distributed.import_rejects``, for 7 days:

.. code-block:: cql

   SELECT file, position, host_id, reason FROM system_distributed.import_rejects
     WHERE task_id = 0ab14d19-4ee8-4b0b-a6b3-3b2c2c3c0d2c;

* ``file`` is the file, by its place in ``files`` of ``system.imports``, counted from 0.
* ``position`` is the byte offset in the file where the row starts.
* ``host_id`` is the node that read the row.
* ``reason`` says what is wrong, for example ``not a valid int for column v``.

Neither this table nor the error of a failed load holds values from the file. Like the other tables of
``system_distributed``, the table has three replicas even in a smaller cluster, so read it with ``CONSISTENCY ONE`` there. Only
superusers, and roles that were granted ``SELECT`` on it, can read it. If many rows are rejected, some may only be counted.

Semantics
.........

* All rows of a file are written with the same timestamp, the time at which the load started. Writes made during the load
  are newer.
* If a file has several rows with the same primary key, they are reconciled like writes with equal timestamps. The order of
  the rows in the file doesn't matter. Collections that aren't frozen are merged by element.
* A load is not atomic. Rows become visible while it runs, and those that a failed or aborted load already added stay in the
  table. It is safe to repeat the load.
* ``TRUNCATE`` of the table cancels the loads into it that were requested before, running or waiting, on all nodes, and removes
  what they had loaded, also earlier files of the same load. They end as ``cancelled`` with the error
  ``the table was truncated``. Loads requested after the ``TRUNCATE`` are not affected. If the node that runs a load can't be
  reached, the load stops before it writes its next file, or when the node restarts, and ``TRUNCATE`` waits for the file
  whose tablets are taken already.
* ``DROP TABLE`` ends the loads into the table as ``cancelled``, with the error ``the table was dropped``.
* A load that is aborted ends as ``cancelled``, even if the abort comes when all its rows are in the table already.

Permissions
...........

The user needs the ``MODIFY`` permission on the table. There are no permissions on the files: every user who can modify
some table can load every file in ``import_directory`` into it. Only regular files inside of the directory can be loaded,
and symbolic links aren't followed. If ``import_directory`` isn't set, ``IMPORT`` is disabled. Reading ``system.imports``
requires the ``SELECT`` permission on it.

:doc:`Auditing </operating-scylla/security/auditing>` records the statements in the category ``ADMIN``. When a load ends, there
is another entry, ``ImportEnded|<JSON>``, with its task ID, source, state, number of rows and error.

Clusters
........

Each SSTable is written by one replica, which then copies it to the others. All replicas must be up: a load waits for up to 10
minutes for a node that is down, and then fails. If a node restarts during the load, the load continues by itself.

While a load runs, the tablets of the table don't move, split or merge, and are not repaired. Adding and removing nodes waits
for it too.

Most memory of a node belongs to the cache and the memtables, which can't make room for a load at once. Loads therefore keep to
a fixed part of the memory of each shard: ``import_memory_fraction`` in ``scylla.yaml``, by default 0.1, from 0.01 to 0.5.
The rows wait to be sorted in this memory, together with the buffers that read the file and send and spill the rows. A load
that needs more spills rows to a temporary file in the first data directory, compressed, and sorts them one part of a tablet
at a time. So a file of any size loads in the same memory, and each tablet still gets a single SSTable. All loads on a shard
share it. A larger fraction makes large loads faster, as fewer rows go through the temporary file, but leaves less memory
for reads and writes while a load runs.

Limitations
...........

* Only tables in keyspaces that use tablets are supported.
* Tables with counters, static columns, a default TTL, materialized views, secondary indexes or CDC are not supported.

:doc:`Apache Cassandra Query Language (CQL) Reference </cql/index>`
