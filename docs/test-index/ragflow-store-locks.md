# RAGFlow graph store ownership

Owner: `integrations/ragflow-hawdb/tests/test_store.py` (Python Bindings)
Lane: Python Bindings, Ubuntu 24.04, CPython 3.11, installed release wheel and NetworkX 3.6.1.
Replay: From the repository root with the local wheel and dependencies installed, run `PYTHONPATH=integrations/ragflow-hawdb pytest -q integrations/ragflow-hawdb/tests`.

Direct readers share reads while writers and drop require exclusive access.
Exercise same-process and child-process handles, timeout without mutation,
rename and removal, and interrupted deletion with and without a manifest.
Cover missing catalogs with and without a live reader, repeated drops,
and an interrupted directory sync after manifest removal. A busy retry
must preserve the retirement record. The subprocess cases
include real timeout waits. See #3146 for the shared-reader regression.
