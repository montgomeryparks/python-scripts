---
name: file-feature-service-import
description: Design and implement an ArcGIS tool that reads file-based input, validates it against an explicit schema, previews changes, and inserts or updates records in ArcGIS Feature Service layers. Applies when creating or modifying XLSX, CSV, or other file import tools that upsert hosted feature data.
---

# File-to-Feature-Service Import Tools

Use this skill when a repository task requires an ArcGIS Pro tool to read file-based data and create or update records in one or more ArcGIS Feature Service layers.

This skill defines reusable import-tool standards. It does not define Survey123 XLSForm interpretation. For a Survey123 workbook or XLSForm as schema context, use the `survey123-import-context` skill instead.

## Define the Import Contract

Before implementation, identify and document:

- accepted file format;
- supported workbook sheets or table sections;
- required fields;
- optional fields;
- exact field names;
- duplicate and update keys;
- target feature layer IDs;
- geometry source;
- validation rules;
- preview behavior;
- live import behavior;
- fields that must be omitted when absent.

Do not infer a schema solely from the first data row. Build the contract from an explicit source schema, a target feature layer, or a form/workbook specification.

## ArcGIS Tool Structure

Add an independent tool class in `src/toolboxes/<ToolboxFolder>/`.

Use the repository's standard ArcGIS object pattern:

- `__init__`;
- `getParameterInfo`;
- `isLicensed`;
- `updateParameters`;
- `updateMessages`;
- `execute`;
- `postExecute`.

Use ArcGIS parameters for:

- one or multiple input files;
- validate-only mode;
- derived preview datasets;
- optional service/filter settings;
- output templates or reports.

When a parameter accepts multiple files:

- support `parameter.values`;
- support `parameter.valueAsText`;
- support semicolon-separated text as a fallback;
- strip ArcGIS quote characters;
- remove duplicate paths;
- reject nonexistent and wrong-extension files explicitly.

## Workbook and File Validation

Validate inputs before opening or modifying service data.

For workbooks:

- close `pandas.ExcelFile` handles explicitly;
- validate required sheet names;
- validate exact header names;
- reject extraneous headers when the import contract does not permit extras;
- distinguish required sheets, optional sheets, required fields, and optional fields;
- normalize headers only if the contract explicitly permits it.

For delimited or text files:

- verify encoding and extension;
- read headers separately when practical;
- reject duplicate or missing headers;
- preserve exact field names or apply an explicit alias map.

Validation should return separate errors and warnings. Missing required inputs are errors. Optional sheets or columns should be warnings or allowed, not forced unless the import contract requires them.

## Schema and Data Types

Create explicit raw or staged tables matching the target semantics.

- convert dates explicitly;
- parse integers and floats safely;
- preserve text exactly where text is required;
- reject or report invalid values;
- normalize choice labels only through a documented crosswalk;
- keep import flags separate from feature attributes;
- retain source-file identity for preview diagnostics.

Use `TRY_CAST` or equivalent guards for user-provided values. Do not silently substitute zero, blank, or a domain value unless the contract defines that behavior.

## Feature Service Discovery

Fetch existing target records needed for update matching.

Keep the source of truth explicit:

- feature-service URL;
- target layer ID;
- required `outFields`;
- join/update key fields;
- geometry fields;
- authentication token handling.

Register fetched records in DuckDB or another in-memory structure before row matching.

For inserts and updates:

- derive unique update matches from explicit keys;
- never match only a human-readable label if a stable key exists;
- detect duplicates that may match the same target record;
- mark ambiguous matches as errors or warnings according to the importer contract.

## Geometry

If geometry is not supplied directly:

- look up a station, asset, location, or ID in a reference feature service;
- infer point/line/polygon geometry through a stable join key;
- report missing reference geometry explicitly;
- avoid guessing or creating geometry from partial coordinates.

If the file supplies geometry:

- validate coordinate values and spatial reference;
- normalize coordinate order and units;
- reject incomplete coordinate pairs.

## Preview and Live Import

Implement preview before applyEdits.

Preview datasets should contain:

- source file;
- preview status;
- import status;
- import message;
- stable match key fields;
- only applicable imported fields;
- geometry.

Remove `PREVIEW_SOURCE` unless multiple sources are represented in the same preview dataset.

Keep preview and live import projections synchronized:

- order metadata consistently;
- order imported fields according to the source schema or form order;
- never project unrelated optional fields;
- exclude internal row numbers and flags;
- preserve source file information for diagnosis.

Preview field filtering is also an upload safety requirement.

## Updates Must Not Overwrite Omitted Fields

For update records, include only fields present in the input.

Do not convert omitted optional fields to `NULL` and then include them in applyEdits attributes, because an update can erase existing data.

Use internal boolean import flags or an equivalent mechanism to track whether each field was present.

Strip internal flags before applyEdits. Strip fields whose import flag is false.

For inserts, include required fields and the applicable supplied fields. Do not synthesize unrelated optional fields.

## Validation Messages

Validation messages should include:

- source file;
- field name;
- offending value;
- expected range, format, choice, or required state.

Examples:

- `Invalid PH in 2026.xlsx: 14.5 (must be 0-14)`
- `Unknown STATION: 'ZZZZ999'`
- `Invalid VISIT_TYPE: 'UNKNOWN' (allowed: BIB, BIF, HAB, OTH, NSA)`

Do not emit a generic parser or binder error without the current import stage and relevant workbook context.

## Upsert Behavior

Separate valid rows into:

- inserts;
- updates;
- validation failures;
- duplicates or ambiguous matches.

For updates:

- include `GlobalID`;
- include only imported fields;
- preserve existing geometry unless the import contract explicitly replaces it;
- do not overwrite omitted fields.

For inserts:

- derive geometry from supported lookup or coordinates;
- include required fields;
- include only applicable supplied fields;
- generate preview IDs or feature IDs only for preview, not as imported service values.

In live import mode, use `run_apply_edits` or the repository's established applyEdits helper, with chunking for large batches.

In validation mode, force preview output when data validation errors exist. Warnings may remain preview-only.

## Bulk-Upload Metadata

If the target schema has an audit or notes field:

- define the exact watermark format;
- preserve existing text before the old watermark;
- append or replace the marker deterministically;
- only watermark records whose source field was included.

Do not replace a full notes field if it is omitted from the input.

## Progress Reporting

Use meaningful ArcGIS progress stages:

1. validate files and schemas;
2. fetch reference and existing records;
3. read and normalize files;
4. match and transform rows;
5. apply validation rules;
6. create previews or execute applyEdits.

Update `SetProgressorLabel` with the current file or stage. Include the stage and bounded generated SQL when DuckDB reports parser or binder errors.

## Template Creation

If the importer should support standardized input templates:

- generate exact required and optional sheets;
- generate exact field headers;
- apply required/optional visual distinction;
- freeze headers;
- add filters and sensible widths;
- include comments or notes that explain required fields;
- never include repeat-only or extraneous fields.

Template headers must remain synchronized with importer validation schemas.

## Testing

Test file import tools with:

- synthetic required-sheet and missing-sheet workbooks;
- synthetic missing-column and extraneous-column workbooks;
- mixed-case choice labels;
- invalid ranges and formats;
- update and insert matches;
- duplicate keys and ambiguous matches;
- missing reference geometry;
- omitted optional columns;
- updates that must not overwrite omitted fields;
- real representative files;
- preview DataFrame/feature column sets;
- live applyEdits payload attributes;
- parser/binder failures at each generated SQL stage.

Use a real representative file as an integration test. If it cannot be committed, read it through a local environment variable or ignore it with an informative pytest skip.

Run:

- Python compilation;
- Ruff;
- focused tests;
- full relevant tests;
- the repository toolbox build;
- an ArcGIS Pro smoke test for parameter values, preview layers, and applyEdits.
