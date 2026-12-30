---
name: survey123-import-context
description: Use an ArcGIS Survey123 form package as schema and validation context for an import workbook or repeat-aware import. Applies when interpreting XLSForm survey and choices sheets, media CSV lookup files, JavaScript calculation or validation files, constraints, constraint messages, repeats, and field relevance.
---

# Survey123 Import Context

Use this skill when a user asks to build or update an import tool from an ArcGIS Survey123 form package or XLSForm.

## Purpose

Treat the complete form package as the authoritative source for:

- exact field names;
- field types;
- required fields;
- choice lists;
- choice labels and stored codes;
- repeat groups;
- constraints;
- constraint messages;
- conditional relevance;
- external choice lookups;
- JavaScript calculations;
- JavaScript validation.

Do not infer the import schema only from an existing workbook export or feature service metadata.

## Workbook Inputs

The Survey123 design workbook can contain several sheets:

- `survey`;
- `choices`;
- `settings`;
- form help/reference sheets.

Read the `survey` sheet for field definitions and constraints. Read `choices` for `name` and `label` values. Ignore repeat sections unless the import explicitly uploads repeated records.

When a form package is available, also inspect its supporting folders:

- `media/` for external choice CSVs and other form media;
- `scripts/` for JavaScript calculation, lookup, or validation logic;
- `forminfo.json` or related form metadata for package-specific context;
- attached images or supporting files only when they affect field meaning or choices.

Do not assume external values are present in the `choices` sheet. Search the `survey` sheet for field types that reference external files, especially `select_one_from_file`, `select_multiple_from_file`, and file-backed calculations.

## Media CSV Lookups

A `survey` row may refer to a lookup file instead of an inline choice list, for example:

```text
select_one_from_file sample_status.csv
```

Resolve the referenced file inside the form package's `media/` folder.

For each lookup CSV:

- identify the key/value columns;
- identify the label and stored-name behavior;
- map exact names and labels;
- apply `choice_filter` or other filtering expressions;
- account for case-insensitive labels if imports supply display values;
- preserve visit, record, or row-specific filters.

Example: a BioMon form can reference `media/sample_status.csv`, where allowed statuses vary by `VISIT_TYPE`. The CSV values must be validated together with the controlling field rather than as one global choice list.

## JavaScript Logic

Check the form package's `scripts/` folder when the workbook references JavaScript or custom logic.

Use JavaScript context to understand:

- calculated field values;
- lookup mappings;
- conditional validation;
- cross-field constraints;
- alias resolution;
- repeat or parent-record logic;
- values added or cleaned by custom form code.

Read the actual script behavior rather than guessing from a file name. Document:

- inputs;
- transformations;
- outputs;
- branch conditions;
- defaults;
- validation failures;
- any values excluded from the visible form.

The import tool should reproduce only logic that affects the target import fields. Do not import calculated helper fields unless they are valid target feature fields or required audit fields.

## Required Field Extraction

Start by identifying:

- fields with `required=yes`;
- fields represented by a non-repeat `begin group`;
- fields that the target feature layer requires independently.

Derive required fields from the `required` column and the target feature schema. Represent required fields explicitly in validation. Missing required headers should produce an error naming the workbook and the missing fields.

## Exact Field Names

Import field names must match the Survey123 `name` column exactly.

Reject extraneous fields rather than silently ignoring them. This catches:

- repeat fields;
- internal/calculated fields;
- misspellings and renamed fields.

The allowed list should represent the actual workbook surface, not every Survey123 field.

When a repeat-aware import ignores repeats, mark repeat-only fields as extraneous or unsupported. Keep those repeats out of the primary-row template unless the target tool explicitly imports repeat records.

## Choice Values

Use the XLSForm `choices` sheet to distinguish:

- choice `name`: value stored in the feature field;
- choice `label`: value a stakeholder may enter or read in an export.

If a workbook uses labels instead of names, map labels to names case-insensitively.

Do not reduce choice validation to a generic text check. Verify the label-to-name mapping and applicable visit type.

When a form differs from BioMon:

- map the applicable choice list from `choices`;
- resolve external `media/*.csv` lookups;
- apply `choice_filter` expressions;
- map labels to stored names;
- or retain stored names directly if the target import contract requires them.

Use BioMon's `SAMPLEABLE`, `SAMPLE_STATUS`, and personnel choices as examples of the pattern, not as universal field names.

## Constraints

Read the `constraint` and `constraint_message` columns together.

For every applicable non-repeat field:

1. classify the constraint;
2. implement the corresponding validation;
3. use the workbook's `constraint_message` in the import message when available;
4. include the offending value and the relevant field name;
5. preserve the survey's allowed range or formatting.

Implement constraints as data validation, not as field-name-only presence checks.

## Relevance

Use the `relevant` column to understand whether fields apply only for some visit types.

Do not require irrelevant fields unless the target Survey123 form marks them required independently.

Examples of conditional relevance are form-specific. For example, personnel fields may apply only to a particular visit type, and external status choices may vary with a controlling field. Read the `relevant` expression rather than hardcoding a generic field pattern.

## Workbook Shape

For an import sheet:

- use the sheet name specified by the tool design;
- use exact field names as headers;
- order headers in Survey123 form order;
- create required and optional headers consistently;
- exclude repeat-only fields unless the tool explicitly supports repeat imports.

## Validation Results

Validation should distinguish:

- missing required sheets;
- missing required fields;
- extraneous fields;
- missing required values;
- invalid choice values;
- invalid ranges;
- invalid formats;
- conditional constraint failures;
- unknown stations or duplicate matches.

Messages must be informative and identify the field and offending value.

## Testing

Test with:

- a synthetic workbook with the required fields;
- a synthetic workbook with an incorrect sheet name;
- a synthetic workbook with missing fields;
- a synthetic workbook with extraneous repeat fields;
- mixed-case choice labels;
- labels with and without matching stored codes;
- external media CSV values and filtered choices;
- JavaScript-derived or JavaScript-validated values;
- script branching and cross-field calculations;
- one representative real export;
- invalid values that specifically exercise constraint messages.

Do not call `pandas.read_excel` the only source of truth. Verify workbook values through DuckDB as they are transformed for the tool.
