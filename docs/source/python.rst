Python usage
************

From Python, files of a dataset can be opened without any FUSE mount, as
file objects that many libraries accept in place of a file name.  This page
covers:

- `~datalad_fuse.adapter.DatasetAdapter`: open files of a single dataset;
- `~datalad_fuse.adapter.RemoteFilesystemAdapter`: open files across a dataset
  and its subdatasets;
- the ``datalad`` commands of ``datalad-fuse``, called from Python;
- mounting a dataset with FUSE from Python.

.. note::
   Up to 0.7.0, the adapters lived in ``datalad_fuse.fsspec``, and
   `~datalad_fuse.adapter.RemoteFilesystemAdapter` was called
   ``FsspecAdapter``.  Both old names still work, with a
   :exc:`DeprecationWarning`::

       from datalad_fuse.fsspec import FsspecAdapter  # deprecated
       from datalad_fuse.adapter import RemoteFilesystemAdapter  # use this

The examples use the dandiset cloned in the :doc:`tutorial`, and are run from
the directory containing it:

.. code-block:: python

   nwb_path = "sub-10073/sub-10073_ses-17010302_behavior+ecephys.nwb"


Opening files of a dataset
==========================

`~datalad_fuse.adapter.DatasetAdapter` takes the path to a dataset (or any
git-annex repository), and opens files by their path relative to the
dataset's top directory:

.. code-block:: python

   from contextlib import closing

   from datalad_fuse.adapter import DatasetAdapter

   with closing(DatasetAdapter("000582", caching=False)) as dsa:
       with dsa.open(nwb_path) as f:  # binary mode, like open(..., "rb")
           print(f.read(8))  # b'\x89HDF\r\n\x1a\n'
       with dsa.open("dandiset.yaml", "rt") as f:  # text mode
           print(f.readline())

.. important::
   Many libraries (h5py, PyNWB, zarr, ...) read data *lazily*, only when you
   access them.  The file object must stay open until all data you need have
   been read, so do the reading inside the ``with`` blocks.  Reading after the
   file was closed fails, with h5py with an error mentioning "identifier is
   not of specified type".

``open()`` returns a seekable, read-only file object:

- for files read from disk (not annexed, or with content present), a regular
  Python file object;
- for files read from a URL, an object from the backend that opened it, which
  fetches data as it is read: an fsspec file object from the ``fsspec``
  backend, a `~datalad_fuse.remfile.RemfileWrapper` from ``remfile`` (see
  :ref:`concepts-backends`).

Text mode (``"r"`` or ``"rt"``) accepts ``encoding`` (default ``"utf-8"``) and
``errors`` arguments, as the built-in :func:`open` does.  Writing is not
supported.

The ``caching`` argument is required: ``True`` keeps fetched data in an
on-disk cache inside the dataset, ``False`` only buffers them in memory while
a file is open (see :ref:`caching`).  With ``caching=True``, ``dsa.clear()``
removes the dataset's cache.

The optional ``backends`` argument chooses which backends to read remote
files with, as a comma-separated, priority-ordered string:

.. code-block:: python

   # read every file with fsspec, even if remfile is installed
   DatasetAdapter("000582", caching=False, backends="fsspec")

Without it, the ``datalad.fusefs.backends`` configuration option is used, and
failing that the default ``"remfile,fsspec"``
(`~datalad_fuse.backends.DEFAULT_BACKENDS`).  See :ref:`concepts-backends`
for what the backends do.

.. versionadded:: 0.8.0
   The ``backends`` argument.

In a dataset obtained with a plain ``git clone``, git-annex is not yet
initialized, and the first ``git annex`` command run on it initializes it,
modifying the repository.  To leave such a dataset untouched, pass
``init_annex=False``: then no ``git annex`` command is run, files tracked by
git and annexed files with local content can still be opened, but opening
annexed files without content raises an :exc:`OSError`.  The adapter's
``annex_initialized`` attribute tells whether git-annex was initialized.

.. versionadded:: 0.8.0
   The ``init_annex`` argument.

The adapter starts ``git annex`` processes to answer its queries;
``close()``, called by :func:`contextlib.closing` above, stops them.

.. _python-interactive:

Working interactively
---------------------

When exploring data interactively, e.g. in Jupyter, ``with`` blocks are
impractical.  Open everything step by step instead, and close it in reverse
order when you are done:

.. code-block:: python

   import h5py
   import pynwb

   dsa = DatasetAdapter("000582", caching=True)
   f = dsa.open(nwb_path)
   h5 = h5py.File(f, "r")
   io = pynwb.NWBHDF5IO(file=h5)
   nwbfile = io.read()

   # ... explore nwbfile in further cells ...

   io.close()
   h5.close()
   f.close()
   dsa.close()

Passing file objects to other libraries
---------------------------------------

Anything that reads from a Python file object can read from these.  For
example:

.. code-block:: python

   import json

   import h5py
   import pandas as pd

   with closing(DatasetAdapter("path/to/dataset", caching=True)) as dsa:
       # HDF5, and formats based on it such as NWB
       with dsa.open("data/recording.h5") as f, h5py.File(f, "r") as h5:
           signal = h5["signal"][:1000]
       # tabular text data
       with dsa.open("participants.tsv", "rt") as f:
           participants = pd.read_csv(f, sep="\t")
       # JSON
       with dsa.open("dataset_description.json", "rt") as f:
           description = json.load(f)

Libraries that need a file *name* rather than a file object cannot use these
objects; use a FUSE mount for them (see :ref:`python-mount`).

Inspecting files
----------------

`~datalad_fuse.adapter.DatasetAdapter.get_file_state` tells whether a file is
annexed and whether its content is present, and returns its git-annex key as
an `~datalad_fuse.utils.AnnexKey`:

.. code-block:: python

   with closing(DatasetAdapter("000582", caching=False)) as dsa:
       state, key = dsa.get_file_state(nwb_path)
       print(state)  # FileState.NO_CONTENT
       print(key.size, key.backend)  # 15657857 SHA256E
       for url in dsa.get_urls(str(key)):
           print(url)

which prints the URLs that will be tried, in order:

.. code-block:: text

   FileState.NO_CONTENT
   15657857 SHA256E
   https://api.dandiarchive.org/api/assets/2b9e441b-.../download/
   https://dandiarchive.s3.amazonaws.com/blobs/26a/22c/26a22c31-...?versionId=...

The possible states are described in :doc:`concepts`.
`~datalad_fuse.utils.AnnexKey` can also parse and format keys on its own (see
:doc:`api`).

``get_remote_content()``, on both adapters, does the above in one call: for
an annexed file whose content is not present locally, it returns a
`~datalad_fuse.adapter.RemoteContent` with the key and the URLs, and `None`
for any other file:

.. code-block:: python

   with closing(DatasetAdapter("000582", caching=False)) as dsa:
       content = dsa.get_remote_content(nwb_path)
       if content is not None:
           print(content.key.size, content.urls[0])

.. versionadded:: 0.9.0
   ``get_remote_content()``.


Datasets with subdatasets
=========================

`~datalad_fuse.adapter.RemoteFilesystemAdapter` works on a dataset together
with its installed subdatasets: for each path, it finds the (sub)dataset that
contains it and uses a `~datalad_fuse.adapter.DatasetAdapter` for that
dataset.  It is a context manager:

.. code-block:: python

   from pathlib import Path

   from datalad_fuse.adapter import RemoteFilesystemAdapter

   root = Path("path/to/superdataset").resolve()
   with RemoteFilesystemAdapter(root, caching=False) as fsa:
       path = root / "subdataset" / "data" / "file.nwb"
       print(fsa.get_file_state(path))
       print(fsa.is_under_annex(path))
       with fsa.open(path) as f:
           header = f.read(1024)

.. important::
   Use an absolute ``root``, and absolute paths under it, as above.  Paths
   relative to ``root``, or to the current directory, are not supported.

Besides ``open()``, ``get_file_state()`` and ``is_under_annex()``, it offers
``get_commit_datetime()`` (the date of the last commit of the dataset
containing a path) and ``resolve_dataset()`` (the
`~datalad_fuse.adapter.DatasetAdapter` and relative path used for a path).

Reading files of any dataset from a library
-------------------------------------------

Code that opens files over a long time, such as a library, cannot easily use
an adapter as a context manager.  `~datalad_fuse.adapter.get_shared_adapter`
returns a `~datalad_fuse.adapter.RemoteFilesystemAdapter` rooted at the
filesystem root, shared by all callers passing the same options, and closed
when the interpreter exits:

.. code-block:: python

   import os

   from datalad_fuse.adapter import get_shared_adapter

   adapter = get_shared_adapter(caching=False, init_annex=False)
   path = os.path.abspath(nwb_path)
   with adapter.open(path) as f:
       header = f.read(1024)

.. versionadded:: 0.9.0
   `~datalad_fuse.adapter.get_shared_adapter`.


.. _python-commands:

DataLad commands
================

The commands of ``datalad-fuse`` are available as functions in
``datalad.api`` and as methods of `datalad.api.Dataset`, with the same
options as on the command line (see :doc:`cli`):

.. code-block:: python

   from datalad.api import Dataset

   ds = Dataset("000582")
   res = ds.fsspec_head(nwb_path, bytes=8, result_renderer="disabled")
   print(res[0]["data"])  # b'\x89HDF\r\n\x1a\n'
   ds.fsspec_cache_clear(recursive=True)

Like all DataLad commands, they return result records (dictionaries);
``fsspec_head`` puts the fetched bytes into the ``data`` field of its result.


.. _python-mount:

Mounting from Python
====================

``datalad.api.fusefs`` (or ``Dataset.fusefs``) mounts a dataset, and does not
return until it is unmounted.  To work with a mount from a Python program,
run ``datalad fusefs`` as a separate process instead:

.. code-block:: python

   import os
   import subprocess
   import time

   os.makedirs("mnt", exist_ok=True)
   mount = subprocess.Popen(["datalad", "fusefs", "-d", "000582", "--foreground", "mnt"])
   while mount.poll() is None and not os.path.ismount("mnt"):
       time.sleep(0.1)  # wait until the mount is ready
   try:
       # any code or tool can now open files under mnt/
       with open(os.path.join("mnt", nwb_path), "rb") as f:
           print(f.read(8))
   finally:
       subprocess.run(["fusermount", "-u", "mnt"], check=True)
       mount.wait()

To pass other FUSE mount options, mount the file system class
`~datalad_fuse.fuse_.DataLadFUSE` directly with mfusepy; keyword arguments of
``FUSE()`` become mount options.  ``DataLadFUSE`` needs the absolute path of
the dataset, without symbolic links, as returned by :func:`os.path.realpath`:

.. code-block:: python

   import os

   from mfusepy import FUSE

   from datalad_fuse.fuse_ import DataLadFUSE

   FUSE(
       DataLadFUSE(os.path.realpath("000582"), caching=True),
       "mnt",
       foreground=True,
       ro=True,
   )
