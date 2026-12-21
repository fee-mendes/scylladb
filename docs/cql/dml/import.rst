.. highlight:: cql

.. _import-statement:

IMPORT
^^^^^^

The ``IMPORT`` statement loads CSV, JSON or Parquet files into an existing table. The files can be on the node, in an object
storage like S3, or on an HTTP server:

.. code-block::

   import_statement: IMPORT INTO `table_name` FROM `string` ( ',' `string` )*
                   : [ WITH `option` '=' `value` ( AND `option` '=' `value` )* ]

For instance:

.. code-block:: cql

   IMPORT INTO shop.orders FROM 'orders.parquet';

   IMPORT INTO shop.orders FROM 'daily/orders.csv'
     WITH delimiter = ';' AND nulls = 'delete' AND max_rejected_rows = 100;

   IMPORT INTO shop.orders FROM 's3://exports/2026/orders.parquet';

   IMPORT INTO shop.orders FROM 'https://data.example.com/orders.csv';

   IMPORT INTO shop.orders FROM 's3://exports/2026/*/orders-*.parquet', 's3://exports/fixes.parquet';

The node writes the SSTables of the table directly from the file. The rows don't pass through the memtables or the
commitlog, and nothing is sent to the client. This differs from the ``COPY`` command of :doc:`cqlsh </cql/cqlsh>`, which
reads a file on the client and writes each of its rows with CQL.

The statement checks that the first file fits the table, starts a task, and returns the ID of the task in the column ``task_id``
without waiting for it. A node runs one load at a time and queues the others. The table ``system.imports`` shows the state of
the loads of all nodes, their errors and their results. Loads that ended are removed after 7 days. Only the node that runs a
load knows its progress while it runs:

.. code-block:: cql

   SELECT state, progress, rows, error FROM system.imports WHERE task_id = 0ab14d19-4ee8-4b0b-a6b3-3b2c2c3c0d2c;

The task can also be followed, waited for and aborted with the Task Manager API of that node. The task manager forgets a task
an hour after it ended (``user_task_ttl_in_seconds``).

Restarts and crashes
....................

Once ``IMPORT`` has returned, the load survives a restart or crash of the node. It continues when the node is up again, with
the same task ID. The file is read again, but tablets that were complete aren't written again.

The result is the same as without the interruption: the rows keep the timestamp of the first start, so whatever was written or
deleted since then is still newer.

The file must not change until the load has ended. The load fails if it finds that the file changed, also without a restart.

A load fails for good if the node crashes five times in a row while running it, without completing any tablet in between.

Several files
.............

A statement can name several files, and the last part of a path, or the key of an object, can have the wildcards ``*``, ``?``
and ``[...]``. Neither ``*`` nor ``?`` matches a ``/``, or a ``.`` at the start of a name. A ``\`` makes the character after it
stand for itself, as in ``data\?.csv``. The names are resolved when the
statement runs: files added later are not loaded, and a pattern that matches nothing is an error. HTTP servers can't list their
files, so their URLs can't have wildcards. A load has at most 10,000 files.

The files are loaded one after another, in the order of the statement. The files that a wildcard matches are loaded in the
order of their names, compared as bytes (UTF-8 code points): ``10.csv`` comes before ``9.csv``, and ``B.csv`` before ``a.csv``.
This order doesn't depend on the locale, and it is the order in which S3 and GCS list objects. A file that is named twice,
also by another path or a link, is loaded once, at its first place. The rows of each file have a timestamp one microsecond
newer than those of the file before, so a row in a later file wins over the same row in an earlier one. There is no attempt
to correct the order: name the files so that it is the right one, for example with zero-padded numbers or ISO dates, or fix
the table afterwards.

``system.imports`` shows the files in ``files``, in this order, and how many are done in ``files_done``. ``statistics`` has the
totals, and those of each file in ``per_file``. ``max_rejected_rows`` counts the rejected rows of all files.

Only the first file is checked before the statement returns. Another one that doesn't fit the table, or can't be read, fails the
load when its turn comes, and the files before it stay loaded. After a restart, the load continues with the file it was loading.

Sources
.......

=========================== ======================================================================================
Source                      What it names
=========================== ======================================================================================
``orders.csv``              A file in ``import_directory``, on the node that receives the statement.
``s3://bucket/key``         An object in S3, or in a storage with the same API. The key is written as it is,
                            without percent-encoding.
``gs://bucket/key``         An object in Google Cloud Storage.
``https://host/path``,      A file on an HTTP server. The URL may have a query, for instance with a signature.
``http://host/path``
=========================== ======================================================================================

The address and credentials of an object storage come from ``object_storage_endpoints`` in ``scylla.yaml``. The option
``endpoint`` is the name of an entry there. It can be left out if only one entry has the type of the URL.

The node reads objects and HTTP files with many requests in parallel, each for a part of the file, and repeats those that fail.
If an HTTP server doesn't support range requests, the node first copies the whole file to its data directory, which takes
additional time and disk space. Then it can't tell whether a Parquet file fits the table before the load runs.

Some things don't work with HTTP:

* Files that the server compresses.
* Replies that don't tell the size of the file, as a file that was cut off would look complete.
* Continuing after a restart if the server sends neither an ``ETag`` nor a ``Last-Modified`` header.

The query of a URL is kept in ``system.ingest_jobs`` until the load has ended. ``system.imports`` and the log don't show it.

Options
.......

===================== ================ ===============================================================================
Option                Default          Description
===================== ================ ===============================================================================
``endpoint``          the only one     The entry of ``object_storage_endpoints`` that has the object.
``format``            by file name     ``csv``, ``json`` or ``parquet``.
``delimiter``         ``,``            The character between the fields of a CSV file. The default for ``.tsv`` files
                                       is a tab.
``nulls``             ``keep``         What a null in the file does to a value that is already in the table: ``keep``
                                       leaves it there, ``delete`` deletes it. A key that is missing from a JSON object
                                       counts as a null.
``max_rejected_rows`` ``0``            How many rows that don't fit the table to skip before the load fails.
===================== ================ ===============================================================================

Rejected rows
.............

A row is rejected if it can't be written to the table: a value doesn't fit the type of its column, a key column has no value,
or a CSV row has the wrong number of fields. Up to ``max_rejected_rows`` rows are skipped, and the next one fails the load.
The node that read each skipped row records it in ``system_distributed.import_rejects``, for 7 days:

.. code-block:: cql

   SELECT file, position, host_id, reason FROM system_distributed.import_rejects
     WHERE task_id = 0ab14d19-4ee8-4b0b-a6b3-3b2c2c3c0d2c;

* ``file`` is the file, by its place in ``files`` of ``system.imports``, counted from 0.
* ``position`` is where the row starts: its byte offset in a CSV or JSON file, or its number, counted from 0, in a Parquet file.
* ``host_id`` is the node that read the row.
* ``reason`` says what is wrong, for example ``not a valid int for column v``.

Neither this table nor the error of a failed load holds values from the file, so loads can't show data to users who may only
read these tables. Use ``position`` to find the row in the file. Like the other tables of ``system_distributed``, the table has
three replicas even in a smaller cluster, so read it with ``CONSISTENCY ONE`` there. Only superusers, and roles that were granted
``SELECT`` on it, can read it.

Semantics
.........

* All rows of a file are written with the same timestamp, the time at which the load started. Writes made during the load
  are newer.
* If a file has several rows with the same primary key, they are reconciled like writes with equal timestamps. The order of
  the rows in the file doesn't matter.
* A load is not atomic. Rows become visible while it runs, and those that a failed or aborted load already added stay in the
  table. A load that fails while the file is being read adds nothing of that file.
* ``TRUNCATE`` of the table cancels the loads into it that were requested before, running or waiting, on all nodes, and removes
  what they had loaded, also earlier files of the same load. They end as ``cancelled`` with the error
  ``the table was truncated``. Loads requested after the ``TRUNCATE`` are not affected. If the node that runs a load can't be
  reached, the load stops before it writes its next file, or when the node restarts, and ``TRUNCATE`` waits for the file
  whose tablets are taken already.
* ``DROP TABLE`` ends the loads into the table as ``cancelled``, with the error ``the table was dropped``.
* A load that is aborted through the Task Manager ends as ``cancelled``, like its task, even if the abort comes when all its
  rows are in the table already.

Permissions
...........

By default, ``IMPORT`` can load from every object storage in ``object_storage_endpoints`` and from every HTTP server, but not from
the node itself. Two settings in ``scylla.yaml`` change that:

* ``import_directory`` is the directory for files on the node. Local files can't be loaded unless it is set. Only regular files
  inside it can be loaded, and symbolic links aren't followed. Paths are relative to it.
* ``import_url_prefixes`` lists the URLs that can be loaded: those that start with one of the entries, like
  ``https://data.example.com/exports/`` or ``s3://bucket/prefix/``. An entry for a bucket applies to the bucket of that name in
  every endpoint of the type. Two entries are special:

  * ``remote``, the default, allows all objects and HTTP servers, except addresses of the node, link-local addresses, and the
    metadata services that give a cloud machine its credentials.
  * ``*`` allows all URLs, including those.

  An empty list turns off loading from URLs.

HTTP redirects can only lead to a URL that is allowed too. With ``remote``, other servers in the node's private network are not
blocked. If users of the database must not reach them, or must not read every bucket that the node can, use a list of URLs
instead. ``file://`` URLs are never accepted.

The user needs the ``MODIFY`` permission on the table. There are no permissions on the files: every user who can modify
some table can load everything that these settings allow into it. Reading ``system.imports`` requires the ``SELECT`` permission on it.

Auditing
........

:doc:`Auditing </operating-scylla/security/auditing>` records loads in the category ``ADMIN``, which is audited by default. There
is an entry for each request, also if it was refused, and another one when the load ends:

* The statement, with the query of a URL replaced by ``***``, as it may hold a signature.
* ``ImportRequest|<JSON>`` for a request to the REST API, which has no user.
* ``ImportEnded|<JSON>`` with the task id, source, state, number of rows and error of a load. If the node crashes at that
  moment, there can be two of them.

``system.imports`` also shows the user and the client address of each load, for 7 days after it ended.

Memory
......

Most memory of a node belongs to the cache and the memtables, which can't make room for a load at once. Loads therefore keep to
a fixed part of the memory of each shard: ``import_memory_fraction`` in ``scylla.yaml``, by default 0.1, from 0.01 to
0.5. The rows wait to be sorted in this memory, together with the buffers that read the file and send, spill and write the
rows. A load that needs more spills rows to a temporary file in the data directory, or waits until it has written some, so a
file of any size loads in the same memory. All loads on a shard share it.

The pages of a Parquet file count too. A shard needs room for one page of each column at once, both compressed and
decompressed, and loads fewer parts of the file at a time if the pages are large. If not even one part fits, the load fails,
and the error says how much memory it needs. Then write the file with smaller pages, or raise ``import_memory_fraction``.

A larger fraction makes large loads faster, as fewer rows go through the temporary files, but leaves less memory for reads
and writes while a load runs. With a small fraction, a shard also reads fewer parts of the file at a time. The metrics
``scylla_ingest_memory_used_bytes`` and ``scylla_ingest_memory_peak_bytes`` show how much of it loads use.

Metrics
.......

Each node exports these metrics:

===================================== =================================================================================
Metric                                Description
===================================== =================================================================================
``scylla_ingest_loads``               Loads of this node by ``state``: ``queued`` or ``running``
``scylla_ingest_loads_ended``         Loads of this node that ended since it started, by ``state``: ``done``,
                                      ``failed`` or ``cancelled``
``scylla_ingest_progress``            Percentage of the work that is done of the load this node runs, or 0
``scylla_ingest_files``               Files that loads of this node loaded completely
``scylla_ingest_input_bytes``         Bytes of these files
``scylla_ingest_retries``             Times a load of this node was interrupted, for instance by another node that went
                                      down, and started again
``scylla_ingest_rows``                Rows that the shard read and did not reject, for loads of any node
``scylla_ingest_rejected_rows``       Rows that the shard rejected
``scylla_ingest_sstables``            SSTables that the shard wrote
``scylla_ingest_sstable_bytes``       Bytes of these SSTables
``scylla_ingest_spilled_bytes``       Bytes of sorted rows that the shard wrote to temporary files
``scylla_ingest_sent_row_bytes``      Bytes of rows that the shard sent to the replica that writes their SSTables
``scylla_ingest_sent_sstable_bytes``  Bytes of SSTables that the shard copied to other replicas
``scylla_ingest_memory_budget_bytes`` Memory that loads may use on the shard, as ``import_memory_fraction`` sets
``scylla_ingest_memory_used_bytes``   Memory that loads use on the shard
``scylla_ingest_memory_peak_bytes``   The most memory that loads used on the shard since the node started
===================================== =================================================================================

Clusters
........

All nodes with replicas of the table take part in a load. Each reads a part of the file if it is in an object storage or on an
HTTP server that supports range requests, so ``scylla.yaml`` should have the same ``object_storage_endpoints`` and
``import_url_prefixes`` on all of them. A file on the disk of a node is read by that node alone.

Each SSTable is written by one replica, which then copies it to the others. All replicas must be up: a load waits for up to 10
minutes for a node that is down, and then fails. If a node restarts during the load, the load continues by itself.

While a load runs, the tablets of the table don't move, split or merge, and are not repaired. Adding and removing nodes waits for
it too.

Limitations
...........

* Only tables in keyspaces that use tablets are supported.
* Tables with counters, static columns, non-frozen collections, a default TTL, materialized views, secondary indexes or CDC
  are not supported.

:doc:`Apache Cassandra Query Language (CQL) Reference </cql/index>`
