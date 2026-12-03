Analysis Tracker
================

``AnalysisTracker`` runs a Python function and records its arguments, return
value, and start and end times. You can save that record as JSON-LD and as a
human-readable Markdown report. The example uses four temperature readings
defined in the script.

Define the analysis function
----------------------------

With :doc:`FAIRLinked installed <../installation>`, copy the two Python snippets
into the same file. The function computes a mean and counts the readings at or
above a threshold supplied in ``config``.

.. code-block:: python

   from statistics import mean

   from FAIRLinked import AnalysisTracker


   def summarize_temperatures(
       readings: list[float], config: dict[str, float], round_digits: int = 1
   ) -> dict[str, float | int]:
       """Compute the mean and count the readings at or above the threshold."""
       threshold = config["threshold_c"]
       return {
           "mean_c": round(mean(readings), round_digits),
           "at_or_above_threshold": sum(reading >= threshold for reading in readings),
       }

Track the call and save the record
----------------------------------

Pass the function and its arguments to ``run_and_track``. On success it returns
the function's result, so you can use that value as usual.

.. code-block:: python

   tracker = AnalysisTracker(
       proj_name="temperature_demo",
       home_path="output/analysis_tracker_demo",
       script_version="1.0",
   )

   summary = tracker.run_and_track(
       summarize_temperatures,
       readings=[19.5, 21.0, 23.5, 26.0],
       config={"threshold_c": 23.0},
   )

   tracker.serialize_analysis_jsonld(license="CC0-1.0")
   tracker.save_report()
   if summary is None:
       raise SystemExit("Analysis failed. Check the saved provenance for details.")

   print(f"Mean temperature = {summary['mean_c']} °C")
   print(f"Readings at or above threshold = {summary['at_or_above_threshold']}")

The mean is **22.5 °C**, and **2** readings meet the threshold. Under
``output/analysis_tracker_demo/``, ``analysis_json/`` contains the JSON-LD and
``reports/`` contains the Markdown summary. Both filenames include the run ID.
If the analysis function raises an exception, the tracker records it and returns
``None``. The example saves the provenance before checking for that result.

Read the JSON-LD
----------------

Open the JSON-LD file and look under ``@graph[0]``. The activity in
``obo:BFO_0000117`` lists its input IDs under ``cco:ont00001921`` and its output
IDs under ``cco:ont00001986``. Look up those IDs in ``dcterms:source``.

.. list-table:: Records from the temperature example
   :header-rows: 1
   :widths: 48 52

   * - Record label
     - What the tracker captures
   * - ``readings``
     - A list with length 4 and shape ``"4"``.
   * - ``config``
     - A dictionary with the key ``threshold_c`` and a child record labeled
       ``config/threshold_c`` containing the value ``23.0``.
   * - ``round_digits``
     - The default argument value ``1``.
   * - ``summarize_temperatures_output``
     - A dictionary with child records for the mean and the count.

The ``config`` record has an ID such as ``mds:config.run123456789012345``.
FAIRLinked builds it from the default ``mds:`` namespace prefix, the argument
name, and the run ID. Its ``@type`` is ``cco:ont00000958``, the Common Core
Ontologies class **Information Content Entity (ICE)**. The
``mds:argumentType`` field records the Python type as ``dictionary``, and the
``config/threshold_c`` record points back to the dictionary through
``mds:containerIdentifier``.
