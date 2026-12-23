# 0.3.3.23

Use `https://w3id.org/mds#` for MDS vocabulary terms so serialized rows retain
their declared ontology classes. Files use `mds:LinkedData` as their type
even when a custom base URI is supplied for instance identifiers.

# 0.3.3.22

Remove generated RDF nodes for columns serialized exclusively as datatype-
property literals, while preserving columns that also serve as entities.

Format row-key and identifier values consistently as strings. Integral numeric
identifiers no longer gain a trailing ``.0``, and source DataFrame values and
dtypes remain unchanged.

Disambiguate serialization URI collisions when multiple columns use the same
ontology class. Colliding nodes retain the class name and add their encoded
column header to the URI; non-colliding URI formats remain unchanged.

# 0.3.3.21

When more than one ontology class has the same normalized term, use the first
match and warn with the selected class and the complete candidate IRI list.

# 0.3.3.20

Default ``MatDatSciDf(infer_relations=False)`` so relationships are explicit
unless ontology-based inference is deliberately enabled.

Automatically call ``MatDatSciDf.add_entity`` for relationship endpoints that
are not already present in the subject lookup and resolve to an ontology class.

Remove fuzzy matching from column-name and relationship-endpoint ontology
resolution. Matching is now deterministic: terms are normalized by removing
whitespace and ignoring capitalization before they are compared.

# 0.3.3.19

Add ``MatDatSciDf.add_entity`` for declaring typed RDF entities that are not
backed by DataFrame columns. Declared entities can participate in object-property
relationships without placeholder columns or values.

Require ``add_column_metadata`` to reference an existing DataFrame column, and
validate relationship endpoints against both columns and declared entities.

# 0.3.3.18

Add an ``infer_relations`` constructor argument to ``MatDatSciDf``. Automatic
domain/range-based relation discovery defaults to ``True`` and can be disabled
with ``infer_relations=False``.

Represent generated row and bulk outputs as distinct ``mds:LinkedData``
instances and attach the selected license to the corresponding instance.

# 0.3.3.15

Create argument for licensing when serializing JSONs with AnalysisGroup

# 0.3.3.14

Ensure that data_relations_dict are generated from jsonlds if no data_relations_dict are given during deserialization.
Preserve semantic relations after reconstruction.

# 0.3.3.13

Fix serialize_row and from_rdf_dir interaction.
New argument added to AnaysisTracker init to allow script versioning tracking.

# 0.3.3.12

Create a version of run_and_track that works with reticulate package in R
Allow for in memory generation of an MDS_DF object from a list of json_lds

# 0.3.3.11

Change row key underscore to dashes

# 0.3.3.10

Change jsonld file name convention. Now file name does not include random letters and timestamps
Add the rdfs:label for serialize_bulk method

# 0.3.3.9

Add an argument in serialization that allows nodes to have rdfs:label
Update functions to accommodate new domain/subdomain predicate

# 0.3.3.7

Include unit helper data

# 0.3.3.6

Improve documentation

# 0.3.3.5

Improve QUDT unit retrieval from metadata row.

# 0.3.3.4

Automatic discovery of relations in the data based on ontology
Code refactoring: serialization and template generator utilizes MatDatSciDf class
Import detection continued development
AnalysisGroup can now accept a pre-existing AnalysisTracker instance

# 0.3.3.3

Add return statement to group analysis run and track
Add import detection functions

# 0.3.3.2

Fix invalid IRI creation in Analysis Tracker
Return error if a function doesn't run with run_and_track


# 0.3.3.1

Include a decorator for the analysis group class

# 0.3.3.0

Version 0.3.3 now includes ways to directly interact and manage metadata programmatically.

Also includes new classes to keep track of the analysis process.

# 0.3.2.13

Deal with numpy data types for when user wants to use datatype properties to connect from instances to literals

# 0.3.2.12

Force numpy data types to python types

# 0.3.2.11

Update rdflib dependency
Fix license path problem
Fix xsd namespace

# 0.3.2.10

Fix node duplication
Fix inability to serialize numpy float objects

# 0.3.2.9

Update documentation for clearer instructions on how to specify `prop_column_pair_dict`.
Fix link to `resources` folder
Fix deserialization functions
In input prompts for QBWorkflow, change 'ORC_ID' to 'ORCID iD'


# 0.3.2.8

Fix missing key "mds" in bindings.dict dictionary. This change automatically assigns "mds" to a value in bindings.dict
Fix namespace in base json-ld structure. "mds" is now binded to "https://cwrusdle.bitbucket.io/mds/" instead of "https://cwrusdle.bitbucket.io/mds#"
